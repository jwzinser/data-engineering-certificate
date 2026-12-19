"""
oncall_vendor_load: load the CSV a vendor drops into data/oncall/vendor_drop/<run_id>.csv.

Expected contract with the vendor: columns order_id, customer_id, amount, order_date
(amount as a plain number, order_date as YYYY-MM-DD).
"""
import csv
import os
from datetime import date, datetime

from airflow.sdk import DAG, task

from oncall.common import DATA_ROOT, ensure_tables, upsert

with DAG(
    dag_id="oncall_vendor_load",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    default_args={"retries": 0},
    tags=["oncall"],
    doc_md=__doc__,
) as dag:

    @task
    def locate_vendor_file(run_id=None) -> str:
        path = f"{DATA_ROOT}/vendor_drop/{run_id}.csv"
        if not os.path.exists(path):
            raise FileNotFoundError(path)
        print(f"vendor file: {path} ({os.path.getsize(path)} bytes)")
        return path

    @task
    def load_vendor_orders(path: str, run_id=None) -> int:
        ensure_tables()
        with open(path, newline="") as f:
            reader = csv.DictReader(f)
            print(f"columns received: {reader.fieldnames}")
            rows = [
                (r["order_id"], r["customer_id"], float(r["amount"]),
                 date.fromisoformat(r["order_date"]), run_id)
                for r in reader
            ]
        n = upsert("oncall.vendor_orders",
                   ["order_id", "customer_id", "amount", "order_date", "run_id"], rows, key=["order_id"])
        print(f"loaded {n} vendor orders")
        return n

    load_vendor_orders(locate_vendor_file())
