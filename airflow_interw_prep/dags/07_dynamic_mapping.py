"""
07_dynamic_mapping: fan out over a list decided at run time, then fan back in.

    list_files ──> process[0], process[1], ... process[N-1] ──> total
                   (one mapped task instance per path, run in parallel)

- .partial(bucket="lake")  = arguments that are the SAME for every copy
- .expand(path=...)        = the argument that DIFFERS: one copy per list element
- total receives the list of all mapped return values (a lazy sequence, in map index order)
"""
from datetime import datetime

from airflow.sdk import dag, task


@dag(start_date=datetime(2026, 12, 1), schedule=None, catchup=False,
     tags=["learning", "mapping"])
def dynamic_mapping():

    @task
    def list_files() -> list[str]:
        # decided at run time: in real life an S3 listing, e.g. S3Hook().list_keys(...)
        return ["raw/a.csv", "raw/b.csv", "raw/c.csv"]

    @task
    def process(path: str, bucket: str) -> int:
        rows = len(path) * 10                 # stand-in for reading s3://bucket/path
        print(f"processed s3://{bucket}/{path}: {rows} rows")
        return rows

    @task
    def total(row_counts: list[int]) -> int:
        result = sum(row_counts)
        print(f"total rows: {result}")
        return result

    counts = process.partial(bucket="lake").expand(path=list_files())
    total(counts)


dynamic_mapping()
