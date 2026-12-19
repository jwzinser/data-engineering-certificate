"""The on-call agent: a LangGraph state machine over the MCP tools.

    START → investigate → classify ─┬─ transient & retry-safe & under cap ─→ approve ─┬─ approved → retry ─┬─ success → write_note → END
                ▲                   │                                                └─ rejected ────────┐│
                │                   └─ anything else ────────────────────────────────────────→ write_note ◄┘│
                └──────────────────────────── retry failed again ────────────────────────────────────────────┘

- State is checkpointed in SQLite after every node (thread id = dag:run:task), so a run can
  stop at the approval step, the process can exit, and `cli resume` continues it later.
- `approve` calls `interrupt()`: the graph pauses until a human answers approve/reject.
- The retry decision is enforced in code, not left to the model: only `transient_api` with
  `retry_safe=True` may be retried, and never more than MAX_AGENT_RETRIES times.
- Two interchangeable classifiers: "claude" (Claude investigates with the read-only MCP
  tools, then returns a structured Diagnosis) and "heuristic" (fixed rules, no API calls).
"""
import contextlib
import json
import sqlite3
import time
from typing import Any, TypedDict

from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt

from oncall_agent import config, heuristics, mcp_client
from oncall_agent.airflow_client import AirflowClient
from oncall_agent.schemas import Diagnosis

FALLBACK_BETA = "server-side-fallback-2026-07-01"
MAX_INVESTIGATION_TURNS = 8

INVESTIGATE_SYSTEM = """You are the on-call engineer for a set of Airflow data pipelines.
A task instance has failed. Use the tools to gather evidence about WHY it failed: read the
task log first, then whatever else helps (the DAG source to see what the code expects, run
history to see if failures are new or recurring, table freshness to see the data impact).
Do not guess; base conclusions on what the tools return. When you have enough evidence, stop
calling tools and write a short summary of what you found. You cannot retry tasks yourself."""

CLASSIFY_SYSTEM = """You classify Airflow task failures from the evidence an investigator gathered.
Pick exactly one failure_type. Set retry_safe=true ONLY when re-running the same task unchanged
is likely to succeed and is safe: that is the case for transient errors of an external
dependency (rate limits, 5xx, timeouts). A missing upstream file, a changed input schema or a
bug in our code will fail again on retry, so those are never retry-safe. Quote the decisive
lines from the evidence. If the evidence is inconclusive, use "unknown"."""


class State(TypedDict, total=False):
    dag_id: str
    run_id: str
    task_id: str
    classifier: str            # "claude" | "heuristic"
    auto_approve: bool
    max_retries: int
    retries_used: int
    evidence: list[dict]       # [{"tool", "args", "result"}] from the latest investigation
    summary: str               # investigator's summary (claude mode)
    diagnosis: dict
    diagnoses: list[dict]      # one per investigation round
    actions: list[str]         # human-readable audit trail
    decision: str              # retry | note | rejected | cap_reached
    outcome: str               # final status
    note_path: str
    t_start: float
    t_first_diagnosis: float
    usage: dict                # Claude token usage, summed


# ----------------------------------------------------------------------------- helpers
def _now() -> float:
    return time.time()


def _add_usage(state: State, resp) -> dict:
    u = dict(state.get("usage") or {})
    for k in ("input_tokens", "output_tokens", "cache_read_input_tokens", "cache_creation_input_tokens"):
        u[k] = u.get(k, 0) + (getattr(resp.usage, k, 0) or 0)
    return u


def _render_evidence(evidence: list[dict], limit: int = 6000) -> str:
    parts = []
    for e in evidence:
        parts.append(f"### {e['tool']}({json.dumps(e['args'])})\n{e['result'][:limit]}")
    return "\n\n".join(parts)


def _anthropic():
    import anthropic
    return anthropic


# ----------------------------------------------------------------------------- nodes
def investigate(state: State) -> dict:
    ids = {"dag_id": state["dag_id"], "run_id": state["run_id"], "task_id": state["task_id"]}
    out: dict[str, Any] = {"t_start": state.get("t_start") or _now()}

    if state.get("classifier", "heuristic") == "heuristic":
        # Fixed evidence set: latest log, task state, recent runs of the DAG.
        plan = [("get_task_logs", {**ids, "try_number": 0}),
                ("get_task_state", ids),
                ("get_run_history", {"dag_id": state["dag_id"], "limit": 5})]

        async def gather(s):
            return [{"tool": n, "args": a, "result": await mcp_client.call(s, n, a)} for n, a in plan]
        out["evidence"] = mcp_client.run(gather)
        out["summary"] = ""
        return out

    # Claude mode: a manual tool-use loop over the READ-ONLY MCP tools.
    anthropic = _anthropic()

    async def loop(s):
        client = anthropic.AsyncAnthropic()
        tools = mcp_client.anthropic_tool_defs((await s.list_tools()).tools, include_destructive=False)
        prior = ""
        if state.get("retries_used"):
            prior = (f"\nThe agent already retried this task {state['retries_used']} time(s) and it "
                     f"failed again. Previous diagnosis: {json.dumps(state.get('diagnosis'))}")
        messages = [{"role": "user", "content":
                     f"Failed task: dag_id={ids['dag_id']} run_id={ids['run_id']} task_id={ids['task_id']}.{prior}"}]
        evidence, usage_state, summary = [], dict(state), ""
        for _ in range(MAX_INVESTIGATION_TURNS):
            resp = await client.beta.messages.create(
                model=config.MODEL, max_tokens=8000, system=INVESTIGATE_SYSTEM,
                tools=tools, messages=messages, output_config={"effort": "medium"},
                betas=[FALLBACK_BETA], fallbacks="default",
            )
            usage_state["usage"] = _add_usage(usage_state, resp)
            if resp.stop_reason == "refusal":
                summary = "Investigation stopped: the model declined the request."
                break
            messages.append({"role": "assistant", "content": resp.content})
            calls = [b for b in resp.content if b.type == "tool_use"]
            if resp.stop_reason != "tool_use" or not calls:
                summary = "\n".join(b.text for b in resp.content if b.type == "text")
                break
            results = []
            for b in calls:
                text = await mcp_client.call(s, b.name, b.input)
                evidence.append({"tool": b.name, "args": b.input, "result": text})
                results.append({"type": "tool_result", "tool_use_id": b.id, "content": text[:20000],
                                "is_error": text.startswith("ERROR:")})
            messages.append({"role": "user", "content": results})
        return evidence, summary, usage_state.get("usage", {})

    evidence, summary, usage = mcp_client.run(loop)
    out.update(evidence=evidence, summary=summary, usage=usage)
    return out


def classify(state: State) -> dict:
    if state.get("classifier", "heuristic") == "heuristic":
        log = next((e["result"] for e in state["evidence"] if e["tool"] == "get_task_logs"), "")
        diag = heuristics.classify(log, state["dag_id"], state["task_id"])
        usage = state.get("usage", {})
    else:
        anthropic = _anthropic()
        client = anthropic.Anthropic()
        prompt = (f"Failed task: {state['dag_id']}.{state['task_id']} (run {state['run_id']}).\n"
                  f"Retries already performed by the agent: {state.get('retries_used', 0)}.\n\n"
                  f"Investigator summary:\n{state.get('summary') or '(none)'}\n\n"
                  f"Evidence:\n{_render_evidence(state.get('evidence', []))}")
        resp = client.beta.messages.parse(
            model=config.MODEL, max_tokens=8000, system=CLASSIFY_SYSTEM,
            messages=[{"role": "user", "content": prompt}], output_format=Diagnosis,
            output_config={"effort": "medium"}, betas=[FALLBACK_BETA], fallbacks="default",
        )
        usage = _add_usage(state, resp)
        if resp.stop_reason == "refusal" or resp.parsed_output is None:
            diag = Diagnosis(failure_type="unknown", retry_safe=False, confidence=0.0,
                             root_cause=f"Classifier returned no diagnosis (stop_reason={resp.stop_reason}).",
                             evidence=[], recommended_action="Needs a human to investigate.")
        else:
            diag = resp.parsed_output

    d = diag.model_dump()
    out = {"diagnosis": d, "diagnoses": [*state.get("diagnoses", []), d], "usage": usage,
           "actions": [*state.get("actions", []),
                       f"classified as {d['failure_type']} (retry_safe={d['retry_safe']}, confidence={d['confidence']:.2f})"]}
    if not state.get("t_first_diagnosis"):
        out["t_first_diagnosis"] = _now()
    return out


def route_after_classify(state: State) -> str:
    d = state["diagnosis"]
    retryable = d["failure_type"] == "transient_api" and d["retry_safe"]      # policy enforced in code
    if retryable and state.get("retries_used", 0) < state.get("max_retries", config.MAX_AGENT_RETRIES):
        return "approve"
    return "write_note"


def approve(state: State) -> Command:
    if state.get("auto_approve"):
        return Command(goto="retry", update={"actions": [*state.get("actions", []), "retry auto-approved"]})
    answer = interrupt({                       # the graph pauses here until `cli resume`
        "question": "Retry this task?",
        "task": f"{state['dag_id']}.{state['task_id']} run={state['run_id']}",
        "diagnosis": state["diagnosis"],
        "retries_used": state.get("retries_used", 0),
    })
    if str(answer).lower().startswith("approve"):
        return Command(goto="retry", update={"actions": [*state.get("actions", []), "retry approved by human"]})
    return Command(goto="write_note", update={"decision": "rejected",
                                              "actions": [*state.get("actions", []), "retry rejected by human"]})


def retry(state: State) -> Command:
    ids = {"dag_id": state["dag_id"], "run_id": state["run_id"], "task_id": state["task_id"]}
    n = state.get("retries_used", 0) + 1
    result = json.loads(mcp_client.call_sync("clear_and_retry_task", {
        **ids, "reason": f"agent retry {n}: {state['diagnosis']['root_cause']}"[:500]}))
    actions = [*state.get("actions", []), f"retry {n}: cleared task ({result})"]
    if not result.get("cleared"):
        return Command(goto="write_note", update={"retries_used": n, "decision": "retry", "outcome": "retry_not_possible",
                                                  "actions": actions})

    # Wait for the new attempt (try_number goes up) to finish.
    af, prev, final = AirflowClient(), result["previous_try_number"], "unknown"
    deadline = time.time() + 240
    while time.time() < deadline:
        ti = af.task_instance(**ids)
        if ti["try_number"] > prev and ti["state"] in ("success", "failed", "upstream_failed", "skipped"):
            final = ti["state"]
            break
        time.sleep(3)
    actions.append(f"retry {n}: attempt finished with state={final}")
    if final == "success":
        return Command(goto="write_note", update={"retries_used": n, "decision": "retry",
                                                  "outcome": "resolved_by_retry", "actions": actions})
    return Command(goto="investigate", update={"retries_used": n, "decision": "retry", "actions": actions})


def write_note(state: State) -> dict:
    d = state["diagnosis"]
    retries = state.get("retries_used", 0)
    outcome = state.get("outcome")
    if not outcome:
        if state.get("decision") == "rejected":
            outcome = "retry_rejected"
        elif d["failure_type"] == "transient_api" and retries >= state.get("max_retries", config.MAX_AGENT_RETRIES):
            outcome = "retry_cap_reached"
        else:
            outcome = "needs_human"
    elapsed = (state.get("t_first_diagnosis", _now()) - state.get("t_start", _now()))

    config.NOTES_DIR.mkdir(parents=True, exist_ok=True)
    path = config.NOTES_DIR / f"{state['dag_id']}__{state['run_id']}__{state['task_id']}.md"
    lines = [
        f"# {state['dag_id']}.{state['task_id']} — {d['failure_type']}",
        "",
        f"- **Run:** `{state['run_id']}`",
        f"- **Outcome:** {outcome}",
        f"- **Retry safe:** {d['retry_safe']}  |  **Confidence:** {d['confidence']:.2f}  |  **Classifier:** {state.get('classifier')}",
        f"- **Agent retries used:** {retries} / {state.get('max_retries', config.MAX_AGENT_RETRIES)}",
        f"- **Time to diagnosis:** {elapsed:.1f}s",
        "",
        "## Root cause", d["root_cause"], "",
        "## Evidence", *[f"- {e}" for e in d["evidence"]], "",
        "## Recommended action", d["recommended_action"], "",
        "## What the agent did", *[f"1. {a}" for a in state.get("actions", [])], "",
    ]
    if state.get("summary"):
        lines += ["## Investigator summary", state["summary"], ""]
    path.write_text("\n".join(lines))
    return {"note_path": str(path), "outcome": outcome,
            "actions": [*state.get("actions", []), f"wrote note {path.name}"]}


# ----------------------------------------------------------------------------- graph
def build_graph(checkpointer=None):
    g = StateGraph(State)
    g.add_node("investigate", investigate)
    g.add_node("classify", classify)
    g.add_node("approve", approve, destinations=("retry", "write_note"))
    g.add_node("retry", retry, destinations=("write_note", "investigate"))
    g.add_node("write_note", write_note)
    g.add_edge(START, "investigate")
    g.add_edge("investigate", "classify")
    g.add_conditional_edges("classify", route_after_classify, ["approve", "write_note"])
    g.add_edge("write_note", END)
    return g.compile(checkpointer=checkpointer)


@contextlib.contextmanager
def checkpointer():
    """SQLite checkpointer; state survives process exits (needed for pause/resume)."""
    config.STATE_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(config.STATE_DIR / "checkpoints.sqlite", check_same_thread=False)
    try:
        yield SqliteSaver(conn)
    finally:
        conn.close()


def thread_id(dag_id: str, run_id: str, task_id: str, tag: str = "") -> str:
    return f"{tag + ':' if tag else ''}{dag_id}:{run_id}:{task_id}"
