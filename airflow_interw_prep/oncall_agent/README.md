# Pipeline on-call agent for Airflow

An agent that handles failed Airflow tasks the way an on-call data engineer would:

1. Classifies each failure.
2. Gathers evidence through its own MCP server.
3. Retries **only** transient failures, with a cap and a human approval step.
4. Writes a diagnosis note for everything else.

It's built on LangGraph, so its state is checkpointed and a run can pause for approval and resume later, even from another process.

```
Airflow (Docker) ── REST API v2 ──► MCP server (oncall_agent/mcp_server.py, stdio)
                                         ▲  read-only tools + 1 destructive tool
                                         │
LangGraph agent (agent.py) ──────────────┘
  investigate → classify ─┬─ transient & retry-safe & under cap → approve (interrupt) → retry ─┐
                          └─ everything else ──────────────────────────────► write_note       │
         ▲───────────────────────────── retry failed again ───────────────────────────────────┘
```

## 1. The four failing DAGs (`dags/oncall/`)

Each DAG works on healthy input and fails in one realistic way when the input is bad. The failures are injected through **data and the environment**, not flags in the code, and the DAG and run names are neutral, so nothing in a run's name reveals the label.

| DAG / task | Failure type | How it's injected | What it looks like in the log |
|---|---|---|---|
| `oncall_orders_ingest.wait_for_orders_file` | **late_upstream** | The upstream file is never delivered | `AirflowSensorTimeout` after `Poking for file ...` |
| `oncall_vendor_load.load_vendor_orders` | **schema_change** | The vendor renames or drops a column, adds a currency to amounts, switches to US dates, or capitalizes headers | `KeyError: 'customer_id'`, `could not convert string to float: 'USD 12.50'`, `Invalid isoformat string` |
| `oncall_partner_sync.fetch_inventory` | **transient_api** | The fake partner API returns 503, 429 or times out, 1 or 2 times, then recovers | `HTTPError: 429 ... Too Many Requests`, `ReadTimeout` |
| `oncall_revenue_rollup.rollup` | **code_bug** | Valid data hits a case the code doesn't handle: a store with 0 orders, a day of only refunds, a new region | `ZeroDivisionError`, `max() iterable argument is empty`, `UnboundLocalError` |

Every load writes with an upsert keyed on the natural key, so **retrying is idempotent** and a retry can't duplicate rows. That's the condition that makes automatic retries safe at all.

## 2. MCP server: the agent's only way to touch Airflow

`mcp_server.py` uses the official `mcp` SDK. It talks to the Airflow REST API (v2) and to the warehouse.

| Tool | Kind | What it does |
|---|---|---|
| `list_failed_tasks` | read | Failed task instances of `oncall_*` DAGs |
| `get_task_logs` | read | A task attempt's log, with structured events rendered to text and tracebacks kept |
| `get_dag_source` | read | The DAG's source code (what the code expects) |
| `get_run_history` | read | Recent runs: is this failure new or recurring? |
| `check_table_freshness` | read | Rows and minutes since the last load of an `oncall.*` table (data impact) |
| `get_task_state` | read | State and try number of one task instance |
| `clear_and_retry_task` | **destructive** | Clears a **failed** task so Airflow re-runs it, and records the reason as a task note |

Safety is enforced in the server, not only by the prompt:
- **Scope:** only `oncall_*` DAGs are reachable.
- **SQL:** the table name must match `oncall.<name>`.
- **Failed tasks only:** `clear_and_retry_task` refuses anything that isn't in the `failed` state, and clears with `only_failed=True`.

Claude only ever gets the read-only tools. The retry runs from the graph's `retry` node, after the policy check and the approval.

## 3. The agent (`agent.py`)

| Node | What it does |
|---|---|
| `investigate` | **claude:** a tool-use loop (up to 8 turns) over the read-only MCP tools. **heuristic:** a fixed set of calls (log, task state, run history) |
| `classify` | Produces a `Diagnosis`: failure_type, retry_safe, confidence, root_cause, evidence, recommended_action. **claude:** structured output (`messages.parse` with a Pydantic model). **heuristic:** rules in `heuristics.py` |
| `route` | Retries only if `failure_type == "transient_api"`, `retry_safe` is true, **and** retries used < `MAX_AGENT_RETRIES` (2). This check is code, so a wrong model answer can't trigger a retry of a schema change |
| `approve` | Calls `interrupt()`, which pauses the graph until a human approves or rejects (`--auto-approve` skips it) |
| `retry` | Calls `clear_and_retry_task`, then waits for the new attempt. On success it goes to `write_note`. On another failure it goes back to `investigate`, which reads the new log |
| `write_note` | Writes a Markdown note to `notes/<dag>__<run>__<task>.md`: outcome, root cause, evidence, recommended action and an audit trail of what the agent did |

**Checkpointing:** `SqliteSaver` at `state/checkpoints.sqlite`, with thread id `dag:run:task`. Every node's output is saved, so a paused run survives the process exiting.

**Claude settings:**
- Model `claude-opus-5-5` (override with `ONCALL_MODEL`) at effort `medium`.
- **Server-side refusal fallbacks are on** (`fallbacks="default"`, beta `server-side-fallback-2026-07-01`). If the model declines a request, the API retries it on a fallback model instead of failing.
- A refusal or an empty structured output becomes `unknown`, so the failure gets a note and is never retried.

## 4. Run it

The Airflow stack must be running (`docker compose up -d` in the project folder). Use the shared agents venv:

```bash
cd airflow_interw_prep
PY=~/Documents/.venv-1/bin/python          # pip install -r oncall_agent/requirements.txt if needed

$PY -m oncall_agent.evals.generate_failures --per-type 10     # 40 labeled failures (~2 min)
$PY -m oncall_agent.cli scan                                  # list failed oncall_* tasks
$PY -m oncall_agent.cli diagnose --dag oncall_vendor_load --run <run_id> --task load_vendor_orders
$PY -m oncall_agent.cli diagnose --dag oncall_partner_sync --run <run_id> --task fetch_inventory
#   ⏸ PAUSED for approval  thread=oncall_partner_sync:<run_id>:fetch_inventory
$PY -m oncall_agent.cli pending                               # what's waiting for a human
$PY -m oncall_agent.cli resume --thread 'oncall_partner_sync:<run_id>:fetch_inventory' --decision approve
$PY -m oncall_agent.cli run-all                               # every failed task
```

Add `--classifier claude` to use Claude. It needs Claude API credentials on this machine: `ant auth login   # or set ANTHROPIC_API_KEY`.

## 5. Evals (`evals/`)

`generate_failures.py` first runs each DAG once on healthy input, then triggers 10 failures per type with mixed variants. It shuffles them, gives them neutral run ids, waits until every run finishes, and writes `datasets/latest.jsonl` with the true label of each failure.

`run_eval.py` runs the agent on every labeled failure and reports:

| Metric | Meaning |
|---|---|
| Classification accuracy | First diagnosis vs label, overall and per class, plus the confusion matrix |
| Time to diagnosis | Seconds from the start of the investigation to the first diagnosis |
| False retries | Retries of failures that **weren't** transient. This is the costly mistake: it re-runs a broken load or hammers a dependency |
| Missed retries | Transient failures that weren't retried |
| Retry success | Transient failures resolved by the agent's retries (live mode) |

```bash
$PY -m oncall_agent.evals.run_eval --classifier heuristic --dry-run   # classify only, safe to repeat
$PY -m oncall_agent.evals.run_eval --classifier claude --dry-run      # same dataset, Claude (billed)
$PY -m oncall_agent.evals.run_eval --classifier heuristic             # LIVE: really retries
```

Live mode clears tasks in Airflow, so it can only run once per dataset. Run the dry runs first, and regenerate failures before another live run. Results go to `evals/results/<tag>.md` and `.json`.

### Results so far (40 failures, heuristic baseline)

| Metric | Dry run | Live |
|---|---|---|
| Accuracy | 100% (40/40) | 100% (40/40) |
| Time to diagnosis (mean) | 0.6 s | 0.6 s |
| False retries | 0 | 0 |
| Missed retries | 0 | 0 |
| Transient resolved by retry | — | 10/10 (14 retries: the 4 "fails twice" cases needed 2) |

**Why 100% isn't the end of the story:** I wrote the rules knowing what these failure templates look like, so this baseline measures the pipeline, not real-world accuracy. The interesting comparison is on failures the rules didn't anticipate. Examples: a new exception type, a `KeyError` caused by a code bug rather than a missing column, an API error worded differently. Rules send those to `unknown`, which is safe but unhelpful, while Claude can reason from the DAG source and logs. Adding such a "hard" set, then comparing Claude and heuristic in dry-run mode, is the natural next step.

## 6. What this demonstrates

- **Agents in data engineering:** classification and evidence gathering over real Airflow state.
- **MCP:** the agent's capabilities are a separate server with typed tools, read-only/destructive annotations and server-side guards. Claude Desktop or Claude Code could use the same server.
- **Human in the loop:** `interrupt()` plus a persistent checkpointer, so approval can come minutes or hours later, from another process.
- **Retry safety:**
  - Retries are limited to transient errors, decided in code.
  - Capped at 2.
  - Only failed tasks are cleared.
  - Every action is recorded on the task and in the note.
  - The tasks themselves are idempotent (upserts), so a retry can't duplicate data.
