"""Shared helpers for the on-call demo DAGs (oncall_*).

Each DAG writes to a table in the `oncall` schema of the warehouse DB, with a
`loaded_at` column, so the agent's freshness tool has something real to check.
"""
from airflow.providers.postgres.hooks.postgres import PostgresHook

DATA_ROOT = "/opt/airflow/data/oncall"
WAREHOUSE = "warehouse_db"

DDL = """
CREATE SCHEMA IF NOT EXISTS oncall;
CREATE TABLE IF NOT EXISTS oncall.orders_ingest (
    order_id TEXT PRIMARY KEY, amount NUMERIC(12,2), run_id TEXT, loaded_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS oncall.vendor_orders (
    order_id TEXT PRIMARY KEY, customer_id TEXT, amount NUMERIC(12,2), order_date DATE,
    run_id TEXT, loaded_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS oncall.partner_inventory (
    run_id TEXT, sku TEXT, on_hand INTEGER, loaded_at TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (run_id, sku));
CREATE TABLE IF NOT EXISTS oncall.store_revenue (
    run_id TEXT, store_id TEXT, region TEXT, orders INTEGER, revenue NUMERIC(14,2),
    avg_ticket NUMERIC(12,2), net_revenue NUMERIC(14,2), loaded_at TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (run_id, store_id));
"""


def ensure_tables() -> None:
    # CREATE ... IF NOT EXISTS races when many runs start at once (Postgres raises
    # UniqueViolation). A transaction-level advisory lock serializes the DDL.
    hook = PostgresHook(postgres_conn_id=WAREHOUSE)
    with hook.get_conn() as conn, conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(424242)")
        cur.execute(DDL)
        conn.commit()


def upsert(table: str, columns: list[str], rows: list[tuple], key: list[str]) -> int:
    """Idempotent insert: re-running a task replaces its rows instead of duplicating them."""
    if not rows:
        return 0
    hook = PostgresHook(postgres_conn_id=WAREHOUSE)
    cols = ", ".join(columns)
    marks = ", ".join(["%s"] * len(columns))
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in columns if c not in key) + ", loaded_at = now()"
    sql = (f"INSERT INTO {table} ({cols}) VALUES ({marks}) "
           f"ON CONFLICT ({', '.join(key)}) DO UPDATE SET {updates}")
    with hook.get_conn() as conn, conn.cursor() as cur:
        cur.executemany(sql, rows)
        conn.commit()
    return len(rows)
