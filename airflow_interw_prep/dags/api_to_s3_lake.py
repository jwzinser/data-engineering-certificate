"""
api_to_s3_lake — ingest several APIs into an S3 data lake, transform, write back to S3.

    ensure_bucket
        └─ extract[orders | customers | fx_rates]   API  -> s3://lake/raw/<source>/dt=<ds>/part-NNNN.jsonl
              └─ transform                          raw  -> s3://lake/clean/orders/dt=<ds>/orders.parquet
                    └─ quality_checks               fail fast, no retries
                          └─ build_curated          clean -> s3://lake/curated/daily_sales_by_country/dt=<ds>/
                                                    (+ _SUCCESS marker, + Asset event)

S3 is MinIO locally (console: http://localhost:19001, minioadmin/minioadmin).
The APIs are fake_api/server.py. With real AWS only the `aws_default` connection
changes (drop endpoint_url, use an IAM role) — the DAG code stays the same.

Concepts (search "CONCEPT:"): hooks + connections, dynamic task mapping over
sources, pools for rate limits, per-request retries vs task retries,
pagination, incremental windows (data intervals), idempotent S3 partitions,
passing S3 keys (not data) through XCom, fail-fast data quality, Assets.
"""
from __future__ import annotations

import io
import json
import logging
from datetime import datetime, timedelta

import pandas as pd
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.http.hooks.http import HttpHook
from airflow.sdk import Asset, CronDataIntervalTimetable, Variable, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException
from tenacity import retry_if_exception_type, stop_after_attempt, wait_exponential

from common.callbacks import notify_failure

log = logging.getLogger(__name__)

AWS_CONN = "aws_default"

# CONCEPT: config-driven ingestion. Adding an API = adding one dict.
# Each source has its own connection (base URL + auth header), so credentials
# never appear in code.
SOURCES = [
    {"name": "orders", "conn_id": "orders_api", "endpoint": "/v1/orders",
     "paginated": True, "incremental": True},
    {"name": "customers", "conn_id": "crm_api", "endpoint": "/v2/customers",
     "paginated": True, "incremental": False},     # full snapshot every day
    {"name": "fx_rates", "conn_id": "fx_api", "endpoint": "/latest",
     "paginated": False, "incremental": False},    # one JSON object, not a list
]

CURATED_SALES = Asset("s3://lake/curated/daily_sales_by_country/")

# CONCEPT: per-REQUEST retries (inside the task) for flaky APIs. A 503 on page 7
# retries page 7 only, instead of failing the task and re-fetching pages 1-6.
# Task-level `retries` (default_args) are the second safety net.
HTTP_RETRY = {
    "wait": wait_exponential(multiplier=0.5, max=8),
    "stop": stop_after_attempt(5),
    "retry": retry_if_exception_type(Exception),
    "reraise": True,
}


def _bucket() -> str:
    return Variable.get("lake_bucket", default="lake")


def _read_parquet(s3: S3Hook, key: str) -> pd.DataFrame:
    body = s3.get_key(key, _bucket()).get()["Body"].read()
    return pd.read_parquet(io.BytesIO(body))


def _write_parquet(s3: S3Hook, df: pd.DataFrame, key: str) -> str:
    buf = io.BytesIO()
    df.to_parquet(buf, index=False)
    s3.load_bytes(buf.getvalue(), key=key, bucket_name=_bucket(), replace=True)
    return key


def _clear_prefix(s3: S3Hook, prefix: str) -> None:
    """CONCEPT: idempotency. A re-run must not leave stale files from an earlier
    attempt (e.g. it had 5 pages, now only 4) -> wipe the partition first."""
    old = s3.list_keys(bucket_name=_bucket(), prefix=prefix) or []
    if old:
        s3.delete_objects(bucket=_bucket(), keys=old)
        log.info("Removed %d old objects under %s", len(old), prefix)


@dag(
    dag_id="api_to_s3_lake",
    # CONCEPT: interval timetable. Airflow 3's default cron schedule has a
    # zero-length data interval; for "give me what changed between X and Y" API
    # calls we want a real [start, end) window -> CronDataIntervalTimetable.
    # The run with logical date 2026-12-12 covers [12-12 00:00, 12-13 00:00).
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-eng",
        "retries": 2,
        "retry_delay": timedelta(seconds=20),
        "on_failure_callback": notify_failure,
    },
    tags=["interview-prep", "api", "s3", "minio", "taskflow"],
    doc_md=__doc__,
)
def api_to_s3_lake():

    @task(retries=5, retry_delay=timedelta(seconds=5))
    def ensure_bucket() -> str:
        """Idempotent setup (MinIO may still be starting -> generous retries).

        CONCEPT: check-then-act race. Several runs (e.g. a backfill) can all see
        "no bucket" and all try to create it; all but one get
        BucketAlreadyOwnedByYou. "Already exists" is success, not an error.
        """
        from botocore.exceptions import ClientError

        s3 = S3Hook(aws_conn_id=AWS_CONN)
        if s3.check_for_bucket(_bucket()):
            return _bucket()
        try:
            s3.create_bucket(bucket_name=_bucket())
            log.info("Created bucket %s", _bucket())
        except ClientError as e:
            if e.response["Error"]["Code"] not in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
                raise
            log.info("Bucket %s was created concurrently by another run", _bucket())
        return _bucket()

    # CONCEPT: pool. At most N extract tasks call external APIs at the same time
    # (pool `external_apis`, created in airflow-init with 2 slots).
    @task(pool="external_apis", map_index_template="{{ source_name }}")
    def extract(source: dict, ds=None, data_interval_start=None, data_interval_end=None) -> dict:
        get_current_context()["source_name"] = source["name"]   # label in the UI: extract [orders]

        http = HttpHook(method="GET", http_conn_id=source["conn_id"])
        s3 = S3Hook(aws_conn_id=AWS_CONN)
        prefix = f"raw/{source['name']}/dt={ds}/"
        _clear_prefix(s3, prefix)

        params: dict = {}
        if source["incremental"]:
            # CONCEPT: incremental load. Only ask for this run's window.
            params |= {"updated_since": data_interval_start.isoformat(),
                       "updated_until": data_interval_end.isoformat()}
        if source["name"] == "fx_rates":
            params["date"] = ds

        keys, total, page = [], 0, 1
        while True:
            resp = http.run_with_advanced_retry(
                HTTP_RETRY, endpoint=source["endpoint"],
                data=params | ({"page": page} if source["paginated"] else {}),
            )
            body = resp.json()
            if source["paginated"]:
                records = body["data"]
            else:  # normalize the fx object into rows
                records = [{"currency": c, "usd_per_unit": r, "rate_date": body["date"]}
                           for c, r in body["usd_per_unit"].items()]
            if records:
                # CONCEPT: write each page as it arrives -> constant memory.
                key = f"{prefix}part-{page:04d}.jsonl"
                s3.load_string("\n".join(json.dumps(r) for r in records),
                               key=key, bucket_name=_bucket(), replace=True)
                keys.append(key)
                total += len(records)
            if not source["paginated"] or not body.get("next_page"):
                break
            page = body["next_page"]

        log.info("%s: %d records in %d files under s3://%s/%s",
                 source["name"], total, len(keys), _bucket(), prefix)
        # CONCEPT: XCom carries S3 keys + counts, never the data itself.
        return {"source": source["name"], "keys": keys, "records": total}

    @task
    def transform(extracts: list[dict], ds=None) -> dict:
        s3 = S3Hook(aws_conn_id=AWS_CONN)
        by_source = {e["source"]: e["keys"] for e in extracts}

        def load(name: str) -> pd.DataFrame:
            frames = [pd.read_json(io.StringIO(s3.read_key(k, _bucket())), lines=True)
                      for k in by_source.get(name, [])]
            return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

        orders, customers, fx = load("orders"), load("customers"), load("fx_rates")
        if orders.empty:
            raise AirflowFailException(f"No orders extracted for {ds}")

        raw_rows = len(orders)
        # An order updated twice in the window appears twice: keep the latest version.
        orders["updated_at"] = pd.to_datetime(orders["updated_at"], utc=True)
        orders = (orders.sort_values("updated_at")
                        .drop_duplicates("order_id", keep="last"))

        clean = (orders
                 .merge(customers[["customer_id", "country"]], on="customer_id", how="left")
                 .merge(fx[["currency", "usd_per_unit"]], on="currency", how="left"))
        clean["amount_usd"] = (clean["amount"] * clean["usd_per_unit"]).round(2)
        clean["order_date"] = clean["updated_at"].dt.date.astype(str)

        orders_key = _write_parquet(s3, clean, f"clean/orders/dt={ds}/orders.parquet")
        _write_parquet(s3, customers, f"clean/customers/dt={ds}/customers.parquet")

        meta = {"orders_key": orders_key, "rows": len(clean),
                "duplicates_removed": raw_rows - len(clean)}
        log.info("Transform: %s", meta)
        return meta

    # CONCEPT: data quality gate. AirflowFailException = fail WITHOUT retrying
    # (bad data won't fix itself on a retry).
    @task(retries=0)
    def quality_checks(meta: dict) -> dict:
        df = _read_parquet(S3Hook(aws_conn_id=AWS_CONN), meta["orders_key"])
        problems = []
        if df.empty:
            problems.append("no rows")
        if df["order_id"].duplicated().any():
            problems.append("duplicate order_id")
        if df["amount_usd"].isna().any():
            problems.append(f"{df['amount_usd'].isna().sum()} rows without FX rate")
        if (df["amount_usd"] <= 0).any():
            problems.append("non-positive amounts")
        if df["country"].isna().mean() > 0.01:
            problems.append("more than 1% of orders without a known customer")
        if problems:
            raise AirflowFailException("Quality checks failed: " + "; ".join(problems))
        log.info("Quality checks passed on %d rows", len(df))
        return meta

    @task(outlets=[CURATED_SALES])
    def build_curated(meta: dict, ds=None) -> dict:
        s3 = S3Hook(aws_conn_id=AWS_CONN)
        df = _read_parquet(s3, meta["orders_key"])
        daily = (df.groupby(["order_date", "country"], as_index=False)
                   .agg(orders=("order_id", "count"),
                        revenue_usd=("amount_usd", "sum"),
                        avg_ticket_usd=("amount_usd", "mean"))
                   .round(2)
                   .sort_values("revenue_usd", ascending=False))

        prefix = f"curated/daily_sales_by_country/dt={ds}/"
        _write_parquet(s3, daily, prefix + "data.parquet")
        # CONCEPT: _SUCCESS marker. Downstream readers (Spark, Athena jobs, other
        # teams) only read partitions that have it -> they never see half-written data.
        s3.load_string("", key=prefix + "_SUCCESS", bucket_name=_bucket(), replace=True)

        log.info("Curated %s:\n%s", ds, daily.to_string(index=False))
        return {"key": prefix + "data.parquet", "countries": len(daily),
                "revenue_usd": float(daily["revenue_usd"].sum())}

    raw = extract.expand(source=SOURCES)              # CONCEPT: one mapped task per API
    ensure_bucket() >> raw
    build_curated(quality_checks(transform(raw)))     # deps inferred from data flow


api_to_s3_lake()
