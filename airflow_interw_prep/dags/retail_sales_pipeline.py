"""
retail_sales_pipeline  —  the "complex" DAG of this project.

Daily ETL for a fake retail chain:

  extract (Python, one mapped task per store)
    -> validate raw files (Bash)
    -> clean + transform (Python, pushes metrics to XCom)
    -> branch: any rows?  ── no ──> skip_load
                │ yes
                v
       load (Python hook) -> upsert fact (SQL) -> build summary (SQL)
                -> data quality checks (SQL check operators, in parallel)
                -> publish report (Python, emits an Asset -> triggers another DAG)
    -> archive raw files (Bash)  -> end
    -> cleanup (Bash, ALWAYS runs, even after failures)

Concepts shown (search for "CONCEPT:" in this file):
  BashOperator, PythonOperator, BranchPythonOperator, SQLExecuteQueryOperator,
  SQLCheckOperator, SQLColumnCheckOperator, FileSensor, EmptyOperator,
  TaskGroup, dynamic task mapping, XCom, Jinja templating, Params,
  Variables, Connections, trigger rules, retries, callbacks, Assets,
  idempotency.
"""
from __future__ import annotations

import csv
import logging
import random
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.common.sql.operators.sql import (
    SQLCheckOperator,
    SQLColumnCheckOperator,
    SQLExecuteQueryOperator,
)
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import (
    BranchPythonOperator,
    PythonOperator,
)
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import DAG, Param, TaskGroup, Variable

from common.assets import DAILY_SALES_SUMMARY
from common.callbacks import notify_failure, notify_success

log = logging.getLogger(__name__)

# CONCEPT: Variables. Read them INSIDE tasks or via Jinja ({{ var.value.x }}),
# never at module top level: top-level code runs on every parse (every ~30s).
# The only exception here is STORES, which defines the DAG *shape* (mapping
# input). It is set as an env var (cheap lookup) and has a default.
STORES = Variable.get("stores", default=["NYC", "LA", "CHI", "MIA"], deserialize_json=True)

WAREHOUSE_CONN = "warehouse_db"     # CONCEPT: Connection, defined as AIRFLOW_CONN_WAREHOUSE_DB
DATA_ROOT = "/opt/airflow/data"
RAW_HEADER = "order_id,store_id,sale_date,product,category,quantity,unit_price"

CATALOG = {
    "Laptop": ("Electronics", 999.0),
    "Headphones": ("Electronics", 149.0),
    "Coffee Maker": ("Home", 79.0),
    "Desk Lamp": ("Home", 35.0),
    "Running Shoes": ("Apparel", 120.0),
    "T-Shirt": ("Apparel", 25.0),
    "Novel": ("Books", 18.0),
}


# ---------------------------------------------------------------------------
# Python callables
# ---------------------------------------------------------------------------
def extract_store_sales(store_id: str, ds: str, params: dict, **_) -> str:
    """Simulates pulling one store's sales from a source API and landing a CSV.

    CONCEPT: Airflow injects context values (ds, params, ti, ...) into the
    callable when they appear in its signature.

    CONCEPT: idempotency. The RNG is seeded with (date, store), so re-running
    the same logical date produces exactly the same file.
    """
    rng = random.Random(f"{ds}-{store_id}")
    out_dir = Path(DATA_ROOT) / ds / "raw"
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{store_id}.csv"

    n_orders = 0 if params["simulate_empty_day"] else params["orders_per_store"]
    rows = []
    for i in range(n_orders):
        product = rng.choice(list(CATALOG))
        category, price = CATALOG[product]
        rows.append([
            f"{store_id}-{ds.replace('-', '')}-{i:05d}",
            store_id,
            ds,
            product,
            category,
            rng.randint(1, 5),
            round(price * rng.uniform(0.9, 1.1), 2),
        ])
    # Inject some dirty data so the transform step has something to do.
    if rows:
        rows.append(rows[0])                                   # duplicate
        rows.append([f"{store_id}-BAD-1", store_id, ds, "", "Home", 1, 10])     # missing product
        rows.append([f"{store_id}-BAD-2", store_id, ds, "Novel", "Books", -3, 18])  # negative qty

    with path.open("w", newline="") as f:
        # lineterminator: csv defaults to "\r\n", which breaks the Bash header check.
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(RAW_HEADER.split(","))
        writer.writerows(rows)

    log.info("Wrote %d rows for store %s to %s", len(rows), store_id, path)
    return str(path)  # CONCEPT: return value is pushed to XCom automatically


def transform_sales(ds: str, **_) -> dict:
    """Cleans every raw file for the day and writes one clean CSV.

    Returns a small dict of metrics -> XCom. Keep XComs SMALL (metadata,
    paths, counts); pass big data through files/object storage/tables.
    """
    raw_dir = Path(DATA_ROOT) / ds / "raw"
    clean_path = Path(DATA_ROOT) / ds / "sales_clean.csv"

    seen, clean, dropped = set(), [], {"duplicate": 0, "missing_product": 0, "bad_quantity": 0}
    for raw_file in sorted(raw_dir.glob("*.csv")):
        with raw_file.open() as f:
            for row in csv.DictReader(f):
                if row["order_id"] in seen:
                    dropped["duplicate"] += 1
                    continue
                seen.add(row["order_id"])
                if not row["product"].strip():
                    dropped["missing_product"] += 1
                    continue
                qty = int(row["quantity"])
                if qty <= 0:
                    dropped["bad_quantity"] += 1
                    continue
                price = float(row["unit_price"])
                row["product"] = row["product"].strip().title()
                row["revenue"] = round(qty * price, 2)
                clean.append(row)

    with clean_path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=RAW_HEADER.split(",") + ["revenue"], lineterminator="\n")
        writer.writeheader()
        writer.writerows(clean)

    metrics = {
        "clean_rows": len(clean),
        "dropped": dropped,
        "revenue": round(sum(r["revenue"] for r in clean), 2),
        "clean_path": str(clean_path),
    }
    log.info("Transform metrics: %s", metrics)
    return metrics


def choose_load_path(ti, **_) -> str:
    """CONCEPT: branching. Return the task_id(s) to follow; the others are SKIPPED."""
    metrics = ti.xcom_pull(task_ids="transform_sales")  # CONCEPT: explicit XCom pull
    if metrics and metrics["clean_rows"] > 0:
        return "load.load_to_staging"   # task ids inside a TaskGroup are prefixed "group."
    return "skip_load"


def load_to_staging(ti, ds: str, **_) -> int:
    """CONCEPT: Hooks. Operators are built on hooks; use a hook directly when
    no operator fits. The hook reads credentials from the Connection.
    """
    metrics = ti.xcom_pull(task_ids="transform_sales")
    hook = PostgresHook(postgres_conn_id=WAREHOUSE_CONN)

    with open(metrics["clean_path"]) as f:
        rows = [
            (r["order_id"], r["store_id"], r["sale_date"], r["product"], r["category"],
             int(r["quantity"]), float(r["unit_price"]), float(r["revenue"]))
            for r in csv.DictReader(f)
        ]
    # Make the step re-runnable: clear this day's staging rows first.
    hook.run("DELETE FROM staging.sales_clean WHERE sale_date = %s", parameters=(ds,))
    # For millions of rows you'd use COPY (hook.copy_expert) or a bulk loader instead.
    hook.insert_rows(
        table="staging.sales_clean",
        rows=rows,
        target_fields=["order_id", "store_id", "sale_date", "product", "category",
                       "quantity", "unit_price", "revenue"],
        commit_every=1000,
    )
    return len(rows)


def publish_report(ds: str, **_) -> None:
    hook = PostgresHook(postgres_conn_id=WAREHOUSE_CONN)
    rows = hook.get_records(
        "SELECT store_id, orders, units, revenue, top_category "
        "FROM analytics.daily_sales_summary WHERE sale_date = %s ORDER BY revenue DESC",
        parameters=(ds,),
    )
    log.info("Daily summary for %s:", ds)
    for r in rows:
        log.info("  %-4s orders=%-4s units=%-5s revenue=%-10s top=%s", *r)


def _raise_upstream_failed(**_):
    raise RuntimeError("At least one upstream task failed; failing the DAG run on purpose.")


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------
default_args = {
    # CONCEPT: default_args apply to EVERY task (each task can override).
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=10),
    "on_failure_callback": notify_failure,
}

with DAG(
    dag_id="retail_sales_pipeline",
    description="Daily retail ETL: CSV extracts -> Postgres warehouse -> summary",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",                  # cron also works: "0 6 * * *"
    catchup=False,                      # True = create runs for every missed interval since start_date
    max_active_runs=1,                  # runs share staging tables -> one at a time
    default_args=default_args,
    on_success_callback=notify_success,
    tags=["interview-prep", "etl", "sql", "bash", "python"],
    doc_md=__doc__,                     # shows in the UI "Docs" tab
    params={                            # CONCEPT: Params -> form when you "Trigger DAG w/ config"
        "orders_per_store": Param(200, type="integer", minimum=1, maximum=10_000),
        "simulate_empty_day": Param(False, type="boolean",
                                    description="True -> extract writes no rows -> branch skips the load"),
    },
) as dag:

    start = EmptyOperator(task_id="start")

    # ---- CONCEPT: TaskGroup = visual + logical grouping (ids become "setup.xxx")
    with TaskGroup(group_id="setup") as setup:
        create_schema = SQLExecuteQueryOperator(
            task_id="create_schema",
            conn_id=WAREHOUSE_CONN,
            sql="sql/create_schema.sql",       # path relative to this DAG file
        )
        prepare_dirs = BashOperator(
            task_id="prepare_dirs",
            # CONCEPT: Jinja templating. {{ ds }} renders at RUN time, not parse time.
            bash_command=(
                "mkdir -p {{ var.value.data_root }}/{{ ds }}/raw {{ var.value.data_root }}/archive"
                " && echo \"Running on worker $(hostname) as $(whoami)\""
            ),
        )

    # ---- CONCEPT: dynamic task mapping. One task instance PER store, created at
    # run time. Shows up in the UI as extract_store_sales [0], [1], ...
    extract = PythonOperator.partial(
        task_id="extract_store_sales",
        python_callable=extract_store_sales,
        map_index_template="{{ task.op_kwargs['store_id'] }}",   # nice labels in the UI
    ).expand(op_kwargs=[{"store_id": s} for s in STORES])

    # ---- CONCEPT: Sensor. Waits for a condition. mode="reschedule" frees the
    # worker slot between pokes (vs mode="poke", which holds it).
    wait_for_files = FileSensor(
        task_id="wait_for_last_store_file",
        fs_conn_id="fs_default",
        filepath=f"{DATA_ROOT}/{{{{ ds }}}}/raw/{STORES[-1]}.csv",
        poke_interval=10,
        timeout=300,
        mode="reschedule",
    )

    validate_raw = BashOperator(
        task_id="validate_raw_files",
        # CONCEPT: env + Jinja. Avoid "{#" in bash_command: Jinja reads it as a comment.
        env={"RAW_DIR": "{{ var.value.data_root }}/{{ ds }}/raw", "EXPECTED_HEADER": RAW_HEADER},
        append_env=True,
        bash_command="""
            set -euo pipefail
            total=0
            for f in "$RAW_DIR"/*.csv; do
              header=$(head -n 1 "$f")
              if [ "$header" != "$EXPECTED_HEADER" ]; then
                echo "Bad header in $f: $header"; exit 1
              fi
              rows=$(( $(wc -l < "$f") - 1 ))
              echo "$(basename "$f"): $rows rows"
              total=$(( total + rows ))
            done
            echo "$total"
        """,
        # The LAST line of stdout is pushed to XCom (do_xcom_push=True by default).
    )

    transform = PythonOperator(
        task_id="transform_sales",
        python_callable=transform_sales,
    )

    branch = BranchPythonOperator(
        task_id="has_rows_to_load",
        python_callable=choose_load_path,
    )

    skip_load = EmptyOperator(task_id="skip_load")

    with TaskGroup(group_id="load") as load:
        to_staging = PythonOperator(
            task_id="load_to_staging",
            python_callable=load_to_staging,
        )
        upsert_fact = SQLExecuteQueryOperator(
            task_id="upsert_fact_sales",
            conn_id=WAREHOUSE_CONN,
            sql="sql/upsert_fact_sales.sql",
        )
        build_summary = SQLExecuteQueryOperator(
            task_id="build_daily_summary",
            conn_id=WAREHOUSE_CONN,
            sql="sql/build_daily_summary.sql",
            split_statements=True,          # file has DELETE + INSERT
        )
        to_staging >> upsert_fact >> build_summary

    # ---- CONCEPT: data quality gates. These fail the run if data is wrong.
    with TaskGroup(group_id="quality") as quality:
        # SQLCheckOperator fails if ANY value in the first row is falsy (0, NULL, False).
        rows_loaded = SQLCheckOperator(
            task_id="rows_loaded_today",
            conn_id=WAREHOUSE_CONN,
            sql="SELECT COUNT(*) FROM analytics.fact_sales WHERE sale_date = '{{ ds }}'",
        )
        summary_matches_fact = SQLCheckOperator(
            task_id="summary_matches_fact",
            conn_id=WAREHOUSE_CONN,
            sql="""
                SELECT
                  (SELECT COALESCE(SUM(revenue), 0) FROM analytics.daily_sales_summary
                   WHERE sale_date = '{{ ds }}')
                  =
                  (SELECT COALESCE(SUM(revenue), 0) FROM analytics.fact_sales
                   WHERE sale_date = '{{ ds }}')
            """,
        )
        column_checks = SQLColumnCheckOperator(
            task_id="fact_column_checks",
            conn_id=WAREHOUSE_CONN,
            table="analytics.fact_sales",
            partition_clause="sale_date = '{{ ds }}'",
            column_mapping={
                "order_id": {"null_check": {"equal_to": 0}, "unique_check": {"equal_to": 0}},
                "quantity": {"min": {"greater_than": 0}},
                "revenue": {"min": {"geq_to": 0}},
            },
        )

    report = PythonOperator(
        task_id="publish_report",
        python_callable=publish_report,
        outlets=[DAILY_SALES_SUMMARY],      # CONCEPT: Asset -> triggers sales_report_consumer
    )

    archive = BashOperator(
        task_id="archive_raw_files",
        # CONCEPT: trigger rules. After a branch, one side is SKIPPED; the default
        # rule "all_success" would skip this too. This rule says: run if nothing
        # failed and at least one upstream succeeded.
        trigger_rule="none_failed_min_one_success",
        bash_command=(
            "tar -czf {{ var.value.data_root }}/archive/sales_{{ ds_nodash }}.tar.gz"
            " -C {{ var.value.data_root }}/{{ ds }} raw"
            " && ls -lh {{ var.value.data_root }}/archive/sales_{{ ds_nodash }}.tar.gz"
        ),
    )

    end = EmptyOperator(task_id="end")

    cleanup = BashOperator(
        task_id="cleanup_tmp_files",
        trigger_rule="all_done",            # runs whether upstream succeeded, failed or skipped
        bash_command="rm -f {{ var.value.data_root }}/{{ ds }}/sales_clean.csv && echo cleaned",
        retries=0,
    )

    # ---- CONCEPT: the "watcher" pattern.
    # A DAG run's final state is decided by its LEAF tasks. `cleanup` is all_done,
    # so it succeeds even when something upstream failed -> the run would be
    # marked SUCCESS. The watcher is an extra leaf that only runs (and fails)
    # if any task failed, so the run correctly ends FAILED.
    watcher = PythonOperator(
        task_id="watcher",
        trigger_rule="one_failed",
        python_callable=_raise_upstream_failed,
        retries=0,
    )

    # ---- Dependencies --------------------------------------------------------
    # >> means "upstream >> downstream". Lists fan out / fan in.
    start >> setup >> extract >> wait_for_files >> validate_raw >> transform >> branch
    branch >> [load, skip_load]
    load >> quality >> report >> archive
    skip_load >> archive
    archive >> end >> cleanup

    # Every task feeds the watcher (it must see all failures).
    [t for t in dag.tasks if t is not watcher] >> watcher
