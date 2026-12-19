"""
Generate labeled failures for the on-call agent eval.

For each failure type, set up the scenario through DATA or the ENVIRONMENT (never a flag
in the DAG code), trigger a run with a neutral run_id, and record the ground-truth label:

  late_upstream   oncall_orders_ingest   the upstream orders file never arrives -> sensor timeout
  schema_change   oncall_vendor_load     the vendor file breaks the contract (renamed/missing
                                         column, amount with currency, other date format, header case)
  transient_api   oncall_partner_sync    the partner API fails N times (503 / 429 / timeout), then recovers
  code_bug        oncall_revenue_rollup  valid data hits a latent bug (store with 0 orders,
                                         only refunds, a region the code doesn't handle)

Also runs one healthy run per DAG first, so run history and table freshness look realistic.

Usage (from airflow_interw_prep/, Airflow stack running):
  ~/Documents/.venv-1/bin/python -m oncall_agent.evals.generate_failures --per-type 10
"""
import argparse
import csv
import json
import random
import time
import uuid
from datetime import datetime, timezone

import httpx

from oncall_agent import config
from oncall_agent.airflow_client import AirflowClient

DAGS = {
    "late_upstream": ("oncall_orders_ingest", "wait_for_orders_file"),
    "schema_change": ("oncall_vendor_load", "load_vendor_orders"),
    "transient_api": ("oncall_partner_sync", "fetch_inventory"),
    "code_bug": ("oncall_revenue_rollup", "rollup"),
}

SCHEMA_VARIANTS = ["renamed_amount", "dropped_customer_id", "amount_with_currency", "us_date_format",
                   "capitalized_header"]
API_VARIANTS = [("503", 1), ("429", 1), ("timeout", 1), ("503", 2), ("429", 2)]
BUG_VARIANTS = ["store_with_zero_orders", "all_refunds", "new_region"]


def new_run_id() -> str:
    return f"eval_{uuid.uuid4().hex[:10]}"


def _write_csv(path, header, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(header)
        w.writerows(rows)


# ---- scenario builders: each prepares inputs for `run_id`, returns a variant name ----------

def orders_file(run_id: str, rng: random.Random):
    _write_csv(config.DATA_DIR / "incoming" / run_id / "orders.csv", ["order_id", "amount"],
               [[f"{run_id}-{i}", round(rng.uniform(5, 300), 2)] for i in range(50)])


def vendor_file(run_id: str, rng: random.Random, variant: str | None):
    header = ["order_id", "customer_id", "amount", "order_date"]
    rows = [[f"V{run_id[-6:]}-{i}", f"C{rng.randint(1, 250):04d}", round(rng.uniform(5, 500), 2),
             f"2026-12-{rng.randint(1, 17):02d}"] for i in range(60)]
    if variant == "renamed_amount":
        header[2] = "total_amount"
    elif variant == "dropped_customer_id":
        header.pop(1)
        rows = [[r[0], r[2], r[3]] for r in rows]
    elif variant == "amount_with_currency":
        rows = [[r[0], r[1], f"{r[2]} USD", r[3]] for r in rows]
    elif variant == "us_date_format":
        rows = [[r[0], r[1], r[2], datetime.strptime(r[3], "%Y-%m-%d").strftime("%m/%d/%Y")] for r in rows]
    elif variant == "capitalized_header":
        header = [h.title().replace("_", "") for h in header]          # OrderId, CustomerId, ...
    _write_csv(config.DATA_DIR / "vendor_drop" / f"{run_id}.csv", header, rows)


def sales_file(run_id: str, rng: random.Random, variant: str | None):
    header = ["store_id", "region", "orders", "revenue", "refund"]
    rows = []
    for s in range(1, 9):
        region = rng.choice(["domestic", "eu"])
        for _ in range(3):
            orders = rng.randint(5, 80)
            rows.append([f"S{s:02d}", region, orders, round(orders * rng.uniform(15, 60), 2), "false"])
    if variant == "store_with_zero_orders":
        rows.append(["S09", "domestic", 0, 0.0, "false"])                 # a store that was closed all day
    elif variant == "all_refunds":
        rows = [[r[0], r[1], r[2], r[3], "true"] for r in rows]          # a day with only refunds
    elif variant == "new_region":
        rows.append(["S10", "latam", 12, 480.0, "false"])                # a new store in a new region
    _write_csv(config.DATA_DIR / "sales_drop" / f"{run_id}.csv", header, rows)


def register_incident(run_id: str, mode: str, failures: int):
    r = httpx.post(f"{config.FAKE_API_URL}/admin/incidents",
                   json={"batch": run_id, "failures": failures, "mode": mode}, timeout=10)
    r.raise_for_status()


# ---- main ---------------------------------------------------------------------------------

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--per-type", type=int, default=10)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--no-healthy", action="store_true", help="skip the healthy baseline runs")
    args = ap.parse_args()
    rng = random.Random(args.seed)
    af = AirflowClient()

    for dag_id, _ in DAGS.values():
        af.set_paused(dag_id, False)

    if not args.no_healthy:
        print("healthy baseline runs...")
        for label, (dag_id, _) in DAGS.items():
            run_id = f"healthy_{uuid.uuid4().hex[:8]}"
            {"late_upstream": lambda: orders_file(run_id, rng),
             "schema_change": lambda: vendor_file(run_id, rng, None),
             "transient_api": lambda: None,
             "code_bug": lambda: sales_file(run_id, rng, None)}[label]()
            af.trigger(dag_id, run_id)

    # build the plan, then trigger in shuffled order so types are interleaved
    plan = []
    for label in DAGS:
        for i in range(args.per_type):
            plan.append((label, i))
    rng.shuffle(plan)

    labels = []
    for label, i in plan:
        dag_id, task_id = DAGS[label]
        run_id = new_run_id()
        variant = None
        if label == "late_upstream":
            variant = "file_never_delivered"                  # nothing to write: that's the failure
        elif label == "schema_change":
            variant = SCHEMA_VARIANTS[i % len(SCHEMA_VARIANTS)]
            vendor_file(run_id, rng, variant)
        elif label == "transient_api":
            mode, failures = API_VARIANTS[i % len(API_VARIANTS)]
            variant = f"{mode}_x{failures}"
            register_incident(run_id, mode, failures)
        elif label == "code_bug":
            variant = BUG_VARIANTS[i % len(BUG_VARIANTS)]
            sales_file(run_id, rng, variant)
        af.trigger(dag_id, run_id)
        labels.append({"dag_id": dag_id, "run_id": run_id, "task_id": task_id,
                       "label": label, "variant": variant})
        print(f"triggered {dag_id:24} {run_id}  ({label}/{variant})")

    print(f"\nwaiting for {len(labels)} runs to finish (sensor timeouts take ~30s)...")
    pending = {(l["dag_id"], l["run_id"]) for l in labels}
    deadline = time.time() + 900
    while pending and time.time() < deadline:
        for dag_id, run_id in list(pending):
            if af.dag_run(dag_id, run_id)["state"] in ("success", "failed"):
                pending.discard((dag_id, run_id))
        if pending:
            time.sleep(5)

    for l in labels:
        l["task_state"] = af.task_instance(l["dag_id"], l["run_id"], l["task_id"])["state"]
    bad = [l for l in labels if l["task_state"] != "failed"]
    if bad:
        print(f"WARNING: {len(bad)} runs did not fail as planned: {[(b['run_id'], b['task_state']) for b in bad]}")

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out = config.EVALS_DIR / "datasets" / f"failures_{stamp}.jsonl"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("\n".join(json.dumps(l) for l in labels) + "\n")
    (config.EVALS_DIR / "datasets" / "latest.jsonl").write_text(out.read_text())
    counts = {k: sum(1 for l in labels if l["label"] == k and l["task_state"] == "failed") for k in DAGS}
    print(f"\nwrote {out}  failed-as-planned per type: {counts}")


if __name__ == "__main__":
    main()
