"""
oncall_partner_sync: pull the partner's inventory snapshot from their API.

Retries are deliberately 0 at the Airflow level: the on-call agent decides whether
a failure is transient and worth a retry (capped, and with human approval).
"""
from datetime import datetime

from airflow.providers.http.hooks.http import HttpHook
from airflow.sdk import DAG, task

from oncall.common import ensure_tables, upsert

with DAG(
    dag_id="oncall_partner_sync",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    default_args={"retries": 0},
    tags=["oncall"],
    doc_md=__doc__,
) as dag:

    @task
    def fetch_inventory(run_id=None) -> int:
        ensure_tables()
        hook = HttpHook(method="GET", http_conn_id="partner_api")
        print(f"requesting /v3/inventory for batch {run_id}")
        resp = hook.run("/v3/inventory", data={"batch": run_id}, extra_options={"timeout": 5})
        items = resp.json()["data"]
        rows = [(run_id, i["sku"], i["on_hand"]) for i in items]
        n = upsert("oncall.partner_inventory", ["run_id", "sku", "on_hand"], rows, key=["run_id", "sku"])
        print(f"stored {n} inventory rows")
        return n

    fetch_inventory()
