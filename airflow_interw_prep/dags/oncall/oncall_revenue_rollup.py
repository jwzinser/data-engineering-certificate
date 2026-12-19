"""
oncall_revenue_rollup: per-store revenue rollup from data/oncall/sales_drop/<run_id>.csv.

Input columns: store_id, region, orders, revenue, refund (true/false).
"""
import csv
from datetime import datetime

from airflow.sdk import DAG, task

from oncall.common import DATA_ROOT, ensure_tables, upsert


def tax_rate(region: str) -> float:
    if region == "domestic":
        rate = 0.08
    elif region == "eu":
        rate = 0.20
    return rate


with DAG(
    dag_id="oncall_revenue_rollup",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    default_args={"retries": 0},
    tags=["oncall"],
    doc_md=__doc__,
) as dag:

    @task
    def rollup(run_id=None) -> int:
        ensure_tables()
        path = f"{DATA_ROOT}/sales_drop/{run_id}.csv"
        with open(path, newline="") as f:
            reader = csv.DictReader(f)
            print(f"columns received: {reader.fieldnames}")
            rows = list(reader)
        print(f"{len(rows)} input rows")

        stores: dict[str, dict] = {}
        for r in rows:
            if r["refund"] == "true":
                continue
            s = stores.setdefault(r["store_id"], {"region": r["region"], "orders": 0, "revenue": 0.0})
            s["orders"] += int(r["orders"])
            s["revenue"] += float(r["revenue"])

        best = max(stores, key=lambda k: stores[k]["revenue"])
        print(f"best store: {best}")

        out = []
        for store_id, s in stores.items():
            avg_ticket = round(s["revenue"] / s["orders"], 2)
            net = round(s["revenue"] * (1 - tax_rate(s["region"])), 2)
            out.append((run_id, store_id, s["region"], s["orders"], round(s["revenue"], 2), avg_ticket, net))

        n = upsert("oncall.store_revenue",
                   ["run_id", "store_id", "region", "orders", "revenue", "avg_ticket", "net_revenue"],
                   out, key=["run_id", "store_id"])
        print(f"wrote {n} store rows")
        return n

    rollup()
