"""
oncall_orders_ingest: load the orders file an upstream team drops every run.

The upstream system writes  data/oncall/incoming/<run_id>/orders.csv . The sensor
waits for it; if it doesn't show up within the timeout, the run fails.
"""
import csv
from datetime import datetime

from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import DAG, task

from oncall.common import DATA_ROOT, ensure_tables, upsert

with DAG(
    dag_id="oncall_orders_ingest",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    default_args={"retries": 0},
    tags=["oncall"],
    doc_md=__doc__,
) as dag:

    wait_for_orders_file = FileSensor(
        task_id="wait_for_orders_file",
        fs_conn_id="fs_default",
        filepath=DATA_ROOT + "/incoming/{{ run_id }}/orders.csv",
        poke_interval=5,
        timeout=30,                 # demo-sized SLA for the upstream delivery
        mode="reschedule",
    )

    @task
    def load_orders(run_id=None):
        ensure_tables()
        path = f"{DATA_ROOT}/incoming/{run_id}/orders.csv"
        with open(path, newline="") as f:
            reader = csv.DictReader(f)
            print(f"columns received: {reader.fieldnames}")
            rows = [(r["order_id"], float(r["amount"]), run_id) for r in reader]
        n = upsert("oncall.orders_ingest", ["order_id", "amount", "run_id"], rows, key=["order_id"])
        print(f"loaded {n} orders from {path}")
        return n

    wait_for_orders_file >> load_orders()
