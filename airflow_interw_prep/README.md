# Airflow interview prep (Airflow 3.4 + Docker)

A small project that runs a local Airflow cluster close to how it runs in production. Use it to learn Airflow by running, breaking and reading real DAGs:

- **5 DAGs**, from beginner level up to production-style pipelines, including **API → S3 (MinIO) → transform → S3**
- **Bash, Python and SQL operators**, plus branching, sensors, TaskGroups, dynamic task mapping, XCom, data quality checks, Assets, callbacks and trigger rules
- **A full Docker stack**: CeleryExecutor, Postgres, Redis, api-server, scheduler, dag-processor, worker and triggerer, plus **MinIO** (local S3) and a **fake vendor API**
- **An annotated `airflow.cfg`** that explains the settings that matter when you deploy
- **DAG integrity tests** (pytest)

---

## 1. Project layout

```
airflow_interw_prep/
├── docker-compose.yaml        # the whole cluster (read the header comment)
├── Dockerfile                 # extends apache/airflow:3.4.0 with extra deps
├── requirements.txt           # Python deps baked into the image
├── .env / .env.example        # UID, Fernet key, JWT secret, ports
├── config/airflow.cfg         # MAIN CONFIG FILE, annotated (see section 6)
├── postgres-init/             # creates the "warehouse" DB on first start
├── queries/                   # ready-to-run SQL: Airflow metadata + pipeline results (section 3)
├── dags/
│   ├── 01_basics_operators.py     # Bash -> Python -> SQL, XCom (classic style)
│   ├── 02_taskflow_basics.py      # same ideas with @dag/@task + mapping
│   ├── retail_sales_pipeline.py   # THE complex DAG
│   ├── sales_report_consumer.py   # triggered by an Asset, not by time
│   ├── api_to_s3_lake.py          # APIs -> S3 raw -> clean -> curated (MinIO)
│   ├── sql/                       # templated .sql files used by the pipeline
│   ├── common/                    # shared code: assets, callbacks
│   └── .airflowignore             # folders the DAG processor must not parse
├── fake_api/server.py         # fake vendor APIs (orders, customers, fx) for api_to_s3_lake
├── plugins/                   # custom operators/hooks/macros would go here
├── tests/                     # DAG integrity tests
├── data/                      # files the pipeline writes (git-ignored)
└── logs/                      # task logs (git-ignored)
```

Suggested order: `01_basics_operators`, then `02_taskflow_basics`, then `retail_sales_pipeline`, then `sales_report_consumer`, then `api_to_s3_lake`.

---

## 2. How to launch Airflow

### Prerequisites
- Docker Desktop with **at least 4 GB RAM** (8 GB is better) and 2 CPUs.
- Free ports: **8080** (Airflow UI), **5433** (Postgres), **19000/19001** (MinIO API/console), **8008** (fake API). All can be changed in `.env` (`AIRFLOW_PORT`, `POSTGRES_PORT`, `MINIO_PORT`, `MINIO_CONSOLE_PORT`, `FAKE_API_PORT`).

### First start

```bash
cd airflow_interw_prep

# 1. Environment file (already created for you; recreate if needed)
cp .env.example .env
#    On Linux also set AIRFLOW_UID: echo "AIRFLOW_UID=$(id -u)" >> .env
#    Generate a Fernet key:
#    python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"

# 2. Build the custom image (Dockerfile + requirements.txt)
docker compose build

# 3. One-off init: migrates the metadata DB and creates the admin user
docker compose up airflow-init

# 4. Start everything in the background
docker compose up -d

# 5. Check health (wait until every container says "healthy")
docker compose ps
```

Open **http://localhost:8080** and log in as **airflow / airflow**.

New DAGs start **paused** (`dags_are_paused_at_creation = True`). Unpause them with the toggle in the UI.

### Day-to-day commands

| What | Command |
|---|---|
| Start / stop | `docker compose up -d` / `docker compose down` |
| Wipe everything (DB included) | `docker compose down -v` |
| Follow scheduler logs | `docker compose logs -f airflow-scheduler` |
| Run any Airflow CLI command | `docker compose run --rm airflow-cli airflow <cmd>` |
| Open a shell | `docker compose exec airflow-worker bash` |
| Rebuild after changing requirements | `docker compose build && docker compose up -d` |
| Scale Celery workers | `docker compose up -d --scale airflow-worker=3` |
| Celery monitoring (Flower, :5555) | `docker compose --profile flower up -d` |
| Browse the data lake (MinIO console) | http://localhost:19001 (minioadmin / minioadmin) |
| Call the fake API yourself | `curl -H "X-API-Key: demo-key" "localhost:8008/v2/customers?page=1"` |
| Query the warehouse from your laptop | `psql -h localhost -p 5433 -U airflow warehouse` (password `airflow`) |

### Useful Airflow CLI commands (interviewers like these)

```bash
A="docker compose exec airflow-scheduler airflow"

$A dags list                                   # what got parsed
$A dags list-import-errors                     # why a DAG is missing
$A dags unpause retail_sales_pipeline
$A dags trigger retail_sales_pipeline --logical-date 2026-12-08T00:00:00+00:00
$A dags trigger retail_sales_pipeline -c '{"simulate_empty_day": true}'   # takes the skip branch
$A dags test retail_sales_pipeline 2026-12-08  # run the whole DAG in one process (debugging)
$A tasks test retail_sales_pipeline transform_sales 2026-12-08   # one task, no state saved
$A tasks clear retail_sales_pipeline -s 2026-12-01 -e 2026-12-05 -y   # re-run a date range
$A backfill create --dag-id retail_sales_pipeline --from-date 2026-12-01 --to-date 2026-12-05
$A config get-value core executor              # effective value after env-var overrides
$A config lint                                 # finds deprecated/renamed settings
```

Run the tests:

```bash
docker compose run --rm airflow-cli python -m pytest -q /opt/airflow/tests
```

---

## 3. Connecting to Postgres: run metadata and task results

One Postgres container holds **two databases**:

| Database | What's in it | Who writes it |
|---|---|---|
| `airflow` | **Metadata**: DAGs, DAG runs, task instances and every attempt, XComs, rendered templates, asset events, audit log, connections, users | Airflow itself |
| `warehouse` | **Pipeline results**: `staging.sales_clean`, `analytics.fact_sales`, `analytics.daily_sales_summary`, `public.basics_results` | Your DAGs, through the `warehouse_db` connection |

Credentials: user `airflow`, password `airflow`.

### Ways to connect

**a) psql inside the container (nothing to install):**
```bash
docker compose exec postgres psql -U airflow -d airflow      # metadata
docker compose exec postgres psql -U airflow -d warehouse    # results
```
Useful psql commands: `\l` lists databases, `\c warehouse` switches database, `\dt analytics.*` lists tables, `\d task_instance` describes a table, `\x` toggles wide/vertical output, `\q` quits.

**b) From your laptop** (psql, DBeaver, DataGrip, VS Code SQLTools…). Port 5432 in the container is published as **5433** on your machine, so it doesn't clash with a local Postgres:

| Field | Value |
|---|---|
| Host | `localhost` |
| Port | `5433` (`POSTGRES_PORT` in `.env`) |
| Database | `airflow` or `warehouse` |
| User / password | `airflow` / `airflow` |
| JDBC URL | `jdbc:postgresql://localhost:5433/warehouse` |
| SQLAlchemy URL | `postgresql+psycopg://airflow:airflow@localhost:5433/warehouse` |

```bash
psql "postgresql://airflow:airflow@localhost:5433/airflow"
```

**c) Run the ready-made query files:**
```bash
# All exploration queries for BOTH databases in one file (switches DB with \c)
psql "postgresql://airflow:airflow@localhost:5433/airflow" -f queries/test_queries.sql

docker compose exec -T postgres psql -U airflow -d airflow   -f - < queries/metadata.sql
docker compose exec -T postgres psql -U airflow -d warehouse -f - < queries/warehouse.sql
```

Inside Docker, the hostname is `postgres` and the port is `5432`. That's why the Airflow connection is `postgresql://airflow:airflow@postgres:5432/warehouse`. From your laptop it's `localhost:5433`. Interviewers like asking about this difference.

### The metadata DB: tables worth knowing

| Table | One row per | Key columns |
|---|---|---|
| `dag` | DAG | `is_paused`, `timetable_summary`, `next_dagrun`, `last_parsed_time` |
| `serialized_dag`, `dag_version` | DAG version | the parsed DAG as JSON (what the scheduler actually uses) |
| `dag_run` | DAG run | `run_id`, `run_type` (scheduled/manual/backfill/asset_triggered), `state`, `logical_date`, `conf` |
| `task_instance` | **task attempt** | `state`, `try_number`, `duration`, `hostname`, `operator`, `rendered_map_index`, `working_set` |
| `xcom_v2` | XCom value | `task_instance_id`, `key`, `value` (JSONB) |
| `rtif_v2` | rendered task | `rendered_fields`: the templates after Jinja rendering |
| `asset`, `asset_event`, `dagrun_asset_event` | asset / update / trigger | data lineage between DAGs |
| `log` | audit event | who triggered, cleared or paused what, and when |
| `import_error` | broken DAG file | `filename`, `stacktrace` |
| `connection`, `variable`, `slot_pool` | config objects | passwords are Fernet-encrypted |

> **Airflow 3.4 schema notes**
> - `task_instance` stores **every attempt** (each retry and each clear). Filter on `working_set = true` to get the current state, which is what the UI shows. Older attempts have `archived_reason = 'retry'`.
> - XComs are in **`xcom_v2`**, which links to a task by `task_instance_id`, not by `dag_id`/`run_id`. Join it to `task_instance`.
> - For mapped tasks, `rendered_map_index` holds the label from `map_index_template` (`NYC`, `LA`…).
> - These are internal tables, and their names change between versions (in Airflow 2 they were `xcom`, `map_index` and `task_instance_history`). **Read only**: never UPDATE them by hand. Change state with the UI, CLI or REST API.

### Example: the current state of the latest run

```sql
SELECT ti.task_id, ti.rendered_map_index AS map_label, ti.state, ti.try_number,
       round(ti.duration::numeric, 2) AS secs, ti.operator, ti.hostname AS worker
FROM task_instance ti
WHERE ti.working_set
  AND ti.dag_id = 'retail_sales_pipeline'
  AND ti.run_id = (SELECT run_id FROM dag_run WHERE dag_id = 'retail_sales_pipeline'
                   ORDER BY start_date DESC LIMIT 1)
ORDER BY ti.start_date NULLS LAST;
```
```
           task_id            | map_label |  state  | try_number | secs |        operator         |    worker
------------------------------+-----------+---------+------------+------+-------------------------+--------------
 extract_store_sales          | NYC       | success |          2 | 0.25 | PythonOperator          | 40859e57ca84
 validate_raw_files           |           | success |          4 | 0.20 | BashOperator            | 40859e57ca84
 skip_load                    |           | skipped |          1 |      | EmptyOperator           |
 quality.fact_column_checks   |           | success |          1 | 0.21 | SQLColumnCheckOperator  | 40859e57ca84
 watcher                      |           | skipped |          2 | 0.00 | PythonOperator          |
 ...
```

### Example: task results (XComs) as JSON

```sql
-- Metrics returned by transform_sales, for every run
SELECT ti.run_id,
       (x.value ->> 'clean_rows')::int  AS clean_rows,
       x.value -> 'dropped'             AS dropped,
       (x.value ->> 'revenue')::numeric AS revenue
FROM xcom_v2 x
JOIN task_instance ti ON ti.id = x.task_instance_id
WHERE ti.working_set AND ti.task_id = 'transform_sales' AND x.key = 'return_value';
```
```
                  run_id                  | clean_rows |                          dropped                          |  revenue
------------------------------------------+------------+-----------------------------------------------------------+-----------
 manual__2026-12-10T20:21:52.971336+00:00 |        800 | {"duplicate": 4, "bad_quantity": 4, "missing_product": 4} | 472830.34
 manual__2026-12-10T20:21:55.206466+00:00 |          0 | {"duplicate": 0, "bad_quantity": 0, "missing_product": 0} |         0
```

[queries/metadata.sql](queries/metadata.sql) has 13 queries:

1. latest runs
2. current task states
3. full attempt history of failures
4. success/skipped/failed counts per run
5. every XCom of a run
6. metrics from an XCom's JSON
7. which branch was taken (`skipmixin_key`)
8. the **SQL that actually ran**, after Jinja (`rtif_v2`)
9. asset lineage, producer to consumer
10. task duration stats
11. DAG schedule and next run
12. import errors
13. the audit log

### The task results: `warehouse` DB

```sql
-- Idempotency check: rows == unique_orders, and it stays stable when you clear/re-run a day
SELECT sale_date, count(*) AS rows, count(DISTINCT order_id) AS unique_orders, sum(revenue)
FROM analytics.fact_sales GROUP BY sale_date ORDER BY sale_date;

SELECT * FROM analytics.daily_sales_summary ORDER BY sale_date DESC, revenue DESC;
```
More queries are in [queries/warehouse.sql](queries/warehouse.sql).

### The supported way: the REST API

Querying the metadata DB is good for learning and debugging. For scripts and integrations, use the **stable REST API** at `/api/v2`, because its contract doesn't change between versions. Interactive docs: http://localhost:8080/docs.

```bash
TOKEN=$(curl -s -X POST localhost:8080/auth/token -H 'Content-Type: application/json' \
  -d '{"username":"airflow","password":"airflow"}' | python3 -c 'import sys,json;print(json.load(sys.stdin)["access_token"])')
H="Authorization: Bearer $TOKEN"
API=localhost:8080/api/v2/dags/retail_sales_pipeline

curl -s -H "$H" "$API/dagRuns?limit=5&order_by=-start_date"                       # runs
curl -s -H "$H" "$API/dagRuns/<run_id>/taskInstances"                             # task states
curl -s -H "$H" "$API/dagRuns/<run_id>/taskInstances/transform_sales/xcomEntries/return_value"
curl -s -H "$H" "$API/dagRuns/<run_id>/taskInstances/validate_raw_files/tries"    # attempt history
```
Copy a `run_id` from the first call. Run ids like `manual__2026-12-10T20:21:52.971336+00:00` work as-is in the URL path.

### Where everything is persisted (and what survives `down`)

Both databases (`airflow` = metadata, `warehouse` = results) live in **one Postgres server**, whose files are in a Docker **named volume**:

```yaml
postgres:
  volumes:
    - postgres-db-volume:/var/lib/postgresql/data   # named volume, managed by Docker
volumes:
  postgres-db-volume:
  minio-data:
```

| What | Where it lives | Survives `down` / `up`? | Survives `down -v`? |
|---|---|---|---|
| Metadata DB (runs, task instances, XComs, users, pools, serialized DAGs) | volume `airflow_interw_prep_postgres-db-volume` | ✅ | ❌ |
| `warehouse` DB (fact/summary tables, `lala_results`) | same volume | ✅ | ❌ |
| S3 lake (MinIO bucket `lake`) | volume `airflow_interw_prep_minio-data` | ✅ | ❌ |
| Task logs | `./logs/` (bind mount, a normal folder) | ✅ | ✅ |
| Pipeline files (CSVs, archives) | `./data/` (bind mount) | ✅ | ✅ |
| DAGs, config, plugins | `./dags`, `./config`, `./plugins` (bind mounts) | ✅ | ✅ |
| Fernet key, JWT secret | `.env` | ✅ | ✅ |
| Redis queue | not persisted (container only) | ❌ in-flight messages lost | ❌ |

- `docker compose down` deletes **containers**, never volumes. `-v` also deletes the **named volumes**, so both databases and the lake are gone; run `docker compose up airflow-init` again afterwards.
- You can't browse the volume in Finder: on a Mac it sits inside Docker's Linux VM (`/var/lib/docker/volumes/...`). Inspect it with `docker volume inspect airflow_interw_prep_postgres-db-volume`.
- **Keep the Fernet key with the DB.** Connection passwords stored in the metadata DB are encrypted with it; restore the DB with a different key and they can't be decrypted.
- Losing Redis is harmless: queued tasks are re-queued by the scheduler, because the source of truth is the metadata DB.

**Backup and restore:**

```bash
docker compose exec -T postgres pg_dumpall -U airflow > backup.sql          # both databases
docker compose exec -T postgres pg_dump -U airflow airflow > airflow_meta.sql  # metadata only
cat backup.sql | docker compose exec -T postgres psql -U airflow -d postgres  # restore into a fresh volume
```

**Keeping it small:** the metadata DB grows forever (`task_instance`, `xcom_v2`, `log`, `dag_run`). Purge old rows periodically:

```bash
docker compose exec airflow-scheduler airflow db clean --clean-before-timestamp 2026-12-01 --dry-run   # preview
docker compose exec airflow-scheduler airflow db clean --clean-before-timestamp 2026-12-01 -y
```

**In production** the metadata DB is not a container with a volume. It's a managed Postgres (RDS/Aurora, Cloud SQL, Azure Database; MWAA/Composer/Astronomer run it for you) with automated backups and point-in-time recovery, usually behind **PgBouncer** because every component opens connections. Run `airflow db migrate` on every Airflow upgrade (back up first), and schedule `airflow db clean` as a maintenance DAG.


### Secrets backend: Connections and Variables from Vault

The stack runs a **HashiCorp Vault** container in dev mode, and Airflow is configured to read Connections and Variables from it (`docker-compose.yaml`, block "Secrets backend"):

```yaml
AIRFLOW__SECRETS__BACKEND: airflow.providers.hashicorp.secrets.vault.VaultBackend
AIRFLOW__SECRETS__BACKEND_KWARGS: '{"url": "http://vault:8200", "token": "dev-root-token",
  "mount_point": "secret", "connections_path": "airflow/connections", "variables_path": "airflow/variables"}'
```

`vault-init` seeds the demo secrets on every `up` (dev-mode Vault keeps them in memory only):

| Vault path | Airflow sees it as |
|---|---|
| `secret/airflow/connections/vault_warehouse` (fields `conn_type`, `host`, `login`, `password`, `port`, `schema`) | Connection `vault_warehouse` |
| `secret/airflow/variables/report_owner` (key `value`) | Variable `report_owner` |
| `secret/airflow/variables/demo_precedence` = `from-vault` (and env var `AIRFLOW_VAR_DEMO_PRECEDENCE=from-env-var`) | Variable `demo_precedence` = **`from-vault`** |

**Lookup order** (first match wins): **secrets backend → `AIRFLOW_CONN_*`/`AIRFLOW_VAR_*` env vars → metadata DB.** That's why `demo_precedence` returns the Vault value, and why `lake_bucket` (not in Vault) still comes from its env var.

Try it:

```bash
docker compose exec airflow-scheduler airflow connections get vault_warehouse   # resolved from Vault
docker compose exec airflow-scheduler airflow variables get demo_precedence      # from-vault
docker compose exec airflow-scheduler airflow dags trigger secrets_backend_demo  # DAG 08 uses both
```

- Vault UI: http://localhost:18200 (token `dev-root-token`), or the CLI: `docker compose exec -e VAULT_ADDR=http://127.0.0.1:8200 -e VAULT_TOKEN=dev-root-token vault vault kv get secret/airflow/connections/vault_warehouse`.
- DAG code doesn't change: `conn_id="vault_warehouse"`, `Variable.get("report_owner")`, `{{ var.value.report_owner }}` work exactly as with DB or env-var secrets.
- Secrets from a backend **don't appear** in the UI's Admin → Connections/Variables lists, and aren't in the metadata DB.
- Airflow 3: tasks ask the **API server**, which queries Vault. Setting `[workers] secrets_backend` lets workers query Vault directly (less load on the API server).
- Each lookup misses Vault first for secrets that only exist elsewhere; backends cache optionally (`[secrets] use_cache`).

**AWS Secrets Manager** is the same idea with a different class (amazon provider):

```yaml
AIRFLOW__SECRETS__BACKEND: airflow.providers.amazon.aws.secrets.secrets_manager.SecretsManagerBackend
AIRFLOW__SECRETS__BACKEND_KWARGS: '{"connections_prefix": "airflow/connections", "variables_prefix": "airflow/variables", "region_name": "us-east-1"}'
```

Secret `airflow/connections/my_db` holds the connection (JSON fields or a URI); `airflow/variables/my_var` holds the value. Credentials come from the IAM role of the Airflow pods/instances, never from the config. GCP Secret Manager and Azure Key Vault have equivalent backends.

**In production:** never use the dev root token. Vault uses `auth_type` `approle`, `kubernetes` or `aws_iam`, with a policy that only allows **read** on `secret/airflow/*`. The secrets backend is the standard answer to "where do credentials live?": out of the DAG code, out of the metadata DB, rotated centrally, with access audited by Vault/AWS.

---

## 4. Architecture: what each container does

```
                 ┌──────────────────┐
 browser/API ───►│  api-server:8080 │◄─────────────── workers report state over
                 │  UI + REST +     │                 the Execution API (HTTP + JWT)
                 │  Execution API   │                          ▲
                 └───────┬──────────┘                          │
                         │                                     │
 dags/*.py ─► dag-processor ─► ┌─────────────────┐       ┌─────┴─────────┐
              (parse + serialize)│ Postgres        │       │ Celery worker │──► runs Bash/Python/SQL
                               │ metadata DB     │       └─────▲─────────┘
 scheduler ◄──────────────────►│ (runs, states,  │             │
   │  decides what to run      │  XCom, conns)   │       ┌─────┴──────┐
   └───────── queues tasks ───────────────────────────►  │   Redis    │ (Celery broker)
                               └─────────────────┘       └────────────┘
 triggerer: runs async "deferred" tasks (deferrable sensors) without holding a worker slot
```

| Component | Role | Interview one-liner |
|---|---|---|
| **api-server** | UI, REST API `/api/v2`, Execution API `/execution` | In Airflow 2 this was the "webserver". |
| **scheduler** | Creates DagRuns and decides which task instances are ready | It's the brain: it **doesn't run tasks**, the executor does. |
| **dag-processor** | Parses DAG files and stores serialized DAGs in the DB | A separate process in Airflow 3, so slow DAG files can't slow the scheduler. |
| **executor/worker** | Runs the tasks | Local, Celery, Kubernetes, or several at once. |
| **triggerer** | asyncio loop for deferrable operators | Waiting costs no worker slot. |
| **metadata DB** | Source of truth for all state | Must be Postgres or MySQL in prod. |
| **broker (Redis)** | Queue between scheduler and Celery workers | Only needed for CeleryExecutor. |

**Big Airflow 3 change:** task code no longer opens a connection to the metadata DB. Workers talk to the api-server through the **Task Execution API**. That's why the config needs `execution_api_server_url` and a shared JWT secret.

---

## 5. The DAGs

### `01_basics_operators`: the three core operators
`BashOperator` prints a random number. Its **last stdout line is pushed to XCom**. Next, `PythonOperator` pulls that number and squares it. Last, `SQLExecuteQueryOperator` inserts the result into Postgres, using the Jinja template `{{ ti.xcom_pull(...) }}`.

### `02_taskflow_basics`: TaskFlow API
`@dag` / `@task` / `@task.bash`. Return values become XComs, and passing one task's output into another creates the dependency. `double.expand(n=...)` is **dynamic task mapping**.

### `retail_sales_pipeline`: the complex DAG

```
start
  └─ setup (TaskGroup) ─ create_schema [SQL] , prepare_dirs [Bash]
      └─ extract_store_sales [Python, mapped x4 stores]
          └─ wait_for_last_store_file [FileSensor, reschedule mode]
              └─ validate_raw_files [Bash: header + row counts]
                  └─ transform_sales [Python: dedupe, drop bad rows, revenue → XCom metrics]
                      └─ has_rows_to_load [BranchPython]
                          ├─ load (TaskGroup)
                          │    load_to_staging [Python + PostgresHook]
                          │    → upsert_fact_sales [SQL file, ON CONFLICT]
                          │    → build_daily_summary [SQL file, DELETE+INSERT]
                          │  └─ quality (TaskGroup, parallel)
                          │       rows_loaded_today [SQLCheck]
                          │       summary_matches_fact [SQLCheck]
                          │       fact_column_checks [SQLColumnCheck]
                          │     └─ publish_report [Python, outlets=Asset] ──► triggers sales_report_consumer
                          └─ skip_load [Empty]
                      archive_raw_files [Bash, trigger_rule=none_failed_min_one_success]
                        └─ end → cleanup_tmp_files [Bash, trigger_rule=all_done]
watcher [trigger_rule=one_failed]  ← every task (makes the run FAIL if anything failed)
```

Things to try:
1. **Normal run:** trigger it, then open the Graph view, the logs and the XCom tab of `transform_sales`.
2. **Empty-day branch:** use *Trigger DAG w/ config* with `simulate_empty_day = true`. The load and quality tasks go *skipped*, and archive and end still run.
3. **Break a quality check:** edit `fact_column_checks` to require `revenue` min `> 1000000`. The run fails, the failure callback logs it and the watcher marks the run failed.
4. **Idempotency:** clear a successful run and run it again. `analytics.fact_sales` row counts don't change.
5. **Backfill:** `airflow backfill create ...` (see section 2) loads several past days.

The code marks each idea with `CONCEPT:`, so `grep CONCEPT dags/*.py` gives you a study list.

### `sales_report_consumer`: data-aware scheduling
`schedule=[DAILY_SALES_SUMMARY]` means "run whenever this Asset is updated". It has no cron and no sensor. It runs a SQL query, sends the rows to a TaskFlow task through `.output`, and prints a table.

### `api_to_s3_lake`: APIs → S3 → transform → S3

How API ingestion into a data lake usually looks. S3 is **MinIO** running locally. With real AWS only the `aws_default` connection changes; the DAG code stays the same.

```
ensure_bucket
  └─ extract [orders | customers | fx_rates]   API  → s3://lake/raw/<source>/dt=<ds>/part-NNNN.jsonl     (bronze)
       └─ transform                            raw  → s3://lake/clean/orders/dt=<ds>/orders.parquet      (silver)
            └─ quality_checks                  fail fast, no retries
                 └─ build_curated              clean → s3://lake/curated/daily_sales_by_country/dt=<ds>/ (gold)
                                               + _SUCCESS marker + Asset event
```

The three sources come from [fake_api/server.py](fake_api/server.py). Each behaves like a different vendor:

| Source | Endpoint | Shape | Load type |
|---|---|---|---|
| orders | `/v1/orders?updated_since=&updated_until=&page=` | paginated list | **incremental** (this run's window only) |
| customers | `/v2/customers?page=` | paginated list | full snapshot |
| fx_rates | `/latest?date=` | one JSON object | daily snapshot |

All of them require an `X-API-Key` header and fail 5% of requests with a 503 (`FAKE_API_FAIL_RATE` in `.env`). Some orders also appear twice because they were updated later in the day.

**How it's built.** These are TaskFlow `@task`s using hooks: `HttpHook` for the APIs and `S3Hook` for MinIO. The reasons:

| Concept | Where |
|---|---|
| **Credentials in Connections**, never in code | `AIRFLOW_CONN_AWS_DEFAULT` (MinIO endpoint + keys) and `AIRFLOW_CONN_ORDERS_API` etc. in `docker-compose.yaml`. HTTP connection extras become request headers (the API key). |
| **One mapped task per source** | `extract.expand(source=SOURCES)`. Adding an API means adding one dict, and each source retries and fails separately |
| **Rate limits** | `pool="external_apis"` (2 slots, created in `airflow-init`): at most 2 API extracts at once, across all DAGs |
| **Per-request retries** | `HttpHook.run_with_advanced_retry` + tenacity: a 503 on page 3 retries page 3, not the whole task. Task `retries` are the second safety net |
| **Incremental windows** | `CronDataIntervalTimetable`: each run has a real `[day, next day)` interval. Airflow 3's default cron schedule has a zero-length interval, which would ask the API for nothing |
| **Constant memory** | Each page is written to S3 as it arrives |
| **Idempotent partitions** | `dt=<ds>` paths, the partition is wiped before writing, `replace=True` |
| **XCom carries S3 keys, not data** | `extract` returns `{"keys": [...], "records": n}` |
| **Fail-fast quality** | `AirflowFailException` fails without retrying (bad data won't fix itself) |
| **Safe for readers** | A `_SUCCESS` marker is written last, plus an Asset event for downstream DAGs |
| **Concurrency-safe setup** | `ensure_bucket` treats `BucketAlreadyOwnedByYou` as success. In testing, 3 backfill runs raced to create the bucket |

**Try it:**
```bash
A="docker compose exec airflow-scheduler airflow"
$A dags unpause api_to_s3_lake
$A backfill create --dag-id api_to_s3_lake --from-date 2026-12-10 --to-date 2026-12-12   # 3 days, real intervals
```
Then open the MinIO console (http://localhost:19001) and browse `lake/raw`, `lake/clean` and `lake/curated`. In the Airflow UI, the `extract` task shows one row per source (`orders`, `customers`, `fx_rates`). Its logs show a 503 being retried at the request level.

To read the output from Python inside the containers:
```bash
docker compose exec airflow-worker python -c "
import io, pandas as pd
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
s3 = S3Hook(aws_conn_id='aws_default')
print(sorted(s3.list_keys('lake')))
obj = s3.get_key('curated/daily_sales_by_country/dt=2026-12-12/data.parquet', 'lake')
print(pd.read_parquet(io.BytesIO(obj.get()['Body'].read())))"
```

**Scaling it up in real life:**
- Keep extract as Python + hooks.
- Replace `transform` with `AthenaOperator` (SQL on S3), `GlueJobOperator`, `EmrServerlessStartJobOperator` or Spark on Kubernetes, all with `deferrable=True`. pandas inside a worker only works while the data fits in its memory.
- For one simple GET with no paging, `HttpToS3Operator` replaces the extract task.

**Run ids vs `ds`:** with an interval timetable, `backfill__2026-12-13T00:00:00` processes `ds = 2026-12-12`. The run id is named after `run_after` (when the interval *ends*), and `ds` is when it starts.

### `dags/oncall/` + `oncall_agent/`: a pipeline on-call agent

There are four DAGs that fail on purpose: a late upstream file, a schema change, a flaky API and a real code bug. An agent handles their failures:
- **Tools:** its own MCP server, on top of the Airflow REST API.
- **Classification:** Claude, or a rule-based baseline.
- **Retries:** only transient failures, capped at 2, with a LangGraph `interrupt()` approval step.
- **Notes:** a diagnosis note for everything else.

Evals generate 40 labeled failures and measure accuracy, time to diagnosis and false retries. Full walkthrough: [oncall_agent/README.md](oncall_agent/README.md).

---

## 6. The main config file for deployment: `airflow.cfg`

Airflow reads its settings from **`airflow.cfg`**. The location comes from `$AIRFLOW_CONFIG`, or defaults to `$AIRFLOW_HOME/airflow.cfg`. Here it's `config/airflow.cfg`, mounted at `/opt/airflow/config/airflow.cfg`.

### Precedence (must know)

```
1. Environment variable      AIRFLOW__CORE__PARALLELISM=64          ← wins
2. _CMD / _SECRET variants   AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_CMD="cat /run/secrets/db"
3. airflow.cfg               [core] parallelism = 32
4. Built-in default
```

The pattern is `AIRFLOW__{SECTION}__{KEY}`, with **double** underscores. In containers and Kubernetes you usually configure Airflow **only through env vars** (from the Helm chart values or K8s secrets) and leave the cfg file alone. `docker-compose.yaml` here does the same for the executor, DB, broker and secrets.

### Settings that matter in a deployment

| Section / key | What it controls | Typical prod value |
|---|---|---|
| `core.executor` | Where tasks run | `CeleryExecutor` or `KubernetesExecutor` |
| `database.sql_alchemy_conn` | Metadata DB | Managed Postgres (RDS / Cloud SQL), often behind **PgBouncer** |
| `core.fernet_key` | Encrypts connection passwords in the DB | From a secret; **back it up**, because losing it means losing your connections |
| `core.parallelism` | Max running tasks per scheduler | Sized to worker capacity |
| `core.max_active_tasks_per_dag` | Max running tasks per DAG | Protects shared resources |
| `core.max_active_runs_per_dag` | Max concurrent DagRuns per DAG | Often 1 for pipelines that aren't partition-safe |
| `celery.worker_concurrency` | Task slots per Celery worker | Number of CPUs or more, depending on I/O |
| `dag_processor.min_file_process_interval` | How often each DAG file is re-parsed | 30–300s; higher means less CPU |
| `core.dagbag_import_timeout` | Max seconds to import a DAG file | Keep top-level code fast |
| `core.dags_are_paused_at_creation` | New DAGs start paused | `True` |
| `core.load_examples` | Example DAGs | `False` |
| `scheduler.catchup_by_default` | Backfill missed intervals by default | `False` |
| `logging.remote_logging` + `remote_base_log_folder` | Ship logs to S3/GCS/Azure | **Required** with ephemeral workers (K8s) |
| `secrets.backend` | Read connections and variables from Vault / AWS SM / GCP SM | Use it instead of storing secrets in the DB |
| `api.expose_config` | Shows the config in the UI | `False` |
| `api_auth.jwt_secret` | Signs tokens for the Execution API | Same random value on every component |
| `core.auth_manager` | UI/API auth (FAB, Simple, Keycloak…) | FAB, or SSO through FAB/OAuth |

**Three levels of concurrency limits:** `parallelism` (global), `max_active_tasks_per_dag` and `max_active_runs_per_dag` (per DAG), and **pools** (per shared resource). Tasks can also set `max_active_tis_per_dag`.

### Other deployment files to know
- **`docker-compose.yaml`**: fine for local or a single machine. Not HA.
- **Official Helm chart (`apache-airflow/airflow`) + `values.yaml`**: the standard production setup on Kubernetes. Key values: `executor`, `dags.gitSync`, `logs.persistence` / remote logging, `pgbouncer.enabled`, `workers.replicas` / KEDA autoscaling, `webserverSecretKey`, `fernetKey`.
- **Managed services**: AWS MWAA, GCP Cloud Composer, Astronomer. You supply DAGs, `requirements.txt` and config overrides; they run the rest.
- **`Dockerfile`**: extend the official image and pin `apache-airflow==${AIRFLOW_VERSION}` so pip can't change Airflow's version. Don't use `_PIP_ADDITIONAL_REQUIREMENTS` in prod, because it reinstalls packages on every start.
- **How DAGs get deployed:** bake them into the image, use git-sync as a sidecar, use a shared volume, or use DAG bundles (Airflow 3: versioned bundles from git).

---

## 7. Interview cheat sheet

**Logical date and data interval.** A daily run with logical date 2026-12-08 covers `[12-08, 12-09)` and starts *after* that interval ends. `{{ ds }}` is the logical date. In Airflow 3, **manual runs have no logical date by default**, so `{{ ds }}` is undefined there. `01_basics_operators` shows the workaround (use `run_id` or `dag_run.run_after`).

**catchup vs backfill.** `catchup=True` makes the scheduler create every missed run since `start_date`. Backfill is the same idea started by hand for a date range.

**Idempotency.** Running a task again for the same interval must give the same result. Ways to get it: `ON CONFLICT` upserts, delete-then-insert per partition, deterministic outputs (the extract seeds its RNG with the date), and file paths keyed by `{{ ds }}`. Never use `datetime.now()` inside task logic.

**XCom.** Small metadata only, because it's stored in the metadata DB. Large data goes to S3, tables or files, and you pass the path through XCom. A custom XCom backend can push XComs to object storage.

**Top-level code.** DAG files are re-parsed every ~30s. Don't call DBs or APIs, or read Variables, at module level. Do heavy imports inside tasks.

**Trigger rules.** `all_success` (default), `all_done`, `one_failed`, `one_success`, `none_failed`, `none_failed_min_one_success` (the usual choice for joining branches), `all_skipped`, `always`.

**Sensors.** `poke` holds a worker slot. `reschedule` frees the slot between checks. Deferrable (`deferrable=True`) hands the wait to the triggerer, which is the cheapest option.

**Branching.** `BranchPythonOperator` / `@task.branch` return task id(s) to follow, and every other direct downstream task is **skipped**. Skips propagate, which is why the join needs a non-default trigger rule.

**Dynamic task mapping.** `.partial(...).expand(...)` creates N task instances at run time, based on data.

**DAG run state.** Decided by the **leaf tasks**. An `all_done` cleanup leaf can hide failures, so add a `one_failed` "watcher" leaf, as this repo does.

**Retries and timeouts.** `retries`, `retry_delay`, `retry_exponential_backoff`, `execution_timeout`. There are no SLAs in Airflow 3; use deadline alerts or callbacks instead.

**Connections and Variables.** Lookup order is secrets backend, then env vars (`AIRFLOW_CONN_*`, `AIRFLOW_VAR_*`), then the metadata DB. Hooks hold the connection logic, and operators use hooks.

**Assets (Datasets in Airflow 2).** A producer task sets `outlets=[asset]` and the consumer sets `schedule=[asset]`. You can combine assets with `&` and `|`.

**Executors.** Local: one machine. Celery: a long-running worker pool, fast to start tasks, scales out. Kubernetes: one pod per task, strong isolation, slower start. Airflow 3 lets you run several executors at once and choose one per task with `executor=`.

**Testing.** DagBag import tests in CI (this repo), unit tests for callables, `airflow dags test` for full-DAG runs, and a staging environment.

**What changed in Airflow 2 → 3.** The webserver became the api-server, the dag-processor is a separate process, workers use the Task Execution API with no direct DB access, `airflow.sdk` is the import path for DAG authors, Datasets became Assets, SubDAGs and SLAs were removed, `execution_date` became `logical_date`, there's DAG versioning and bundles, and the UI is new (React).

---

## 8. Troubleshooting

| Symptom | Fix |
|---|---|
| DAG doesn't show up | `airflow dags list-import-errors`; check `.airflowignore`; wait for `refresh_interval` (60s) |
| `UndefinedError: 'ds' is undefined` | Manual run without a logical date (Airflow 3). Pass `--logical-date` or use `run_id` |
| Jinja error in a bash command | `{#` starts a Jinja comment, so avoid `${#var}` inside `bash_command` |
| Permission denied on `logs/` | Set `AIRFLOW_UID=$(id -u)` in `.env`, then run `docker compose up airflow-init` |
| Containers restarting / OOM | Give Docker more memory (4 GB minimum) |
| `port is already allocated` / port in use | Another project holds it (`docker ps` shows which). Change `AIRFLOW_PORT`, `POSTGRES_PORT`, `MINIO_PORT`… in `.env` |
| `pull access denied for minio/minio` | MinIO stopped publishing community images on Docker Hub. This repo uses `cgr.dev/chainguard/minio` |
| `api_to_s3_lake` tasks stuck in *scheduled* | The `external_apis` pool is missing. Run `docker compose up airflow-init`, or `airflow pools set external_apis 2 "APIs"` |
| Need a clean slate | `docker compose down -v && rm -rf logs/* data/*` |
