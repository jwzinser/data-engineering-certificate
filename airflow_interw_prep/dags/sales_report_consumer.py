"""
sales_report_consumer — data-aware scheduling with Assets.

This DAG has NO time schedule. It runs every time `retail_sales_pipeline`'s
`publish_report` task succeeds, because that task lists the Asset in `outlets`.
Mixes a SQL operator (query -> XCom) with TaskFlow tasks.
"""
from datetime import datetime

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import DAG, task

from common.assets import DAILY_SALES_SUMMARY

with DAG(
    dag_id="sales_report_consumer",
    start_date=datetime(2026, 12, 1),
    schedule=[DAILY_SALES_SUMMARY],     # also possible: (asset_a & asset_b) | asset_c
    catchup=False,
    tags=["interview-prep", "assets"],
    doc_md=__doc__,
) as dag:

    # The query result (list of rows) is pushed to XCom by SQLExecuteQueryOperator.
    leaderboard = SQLExecuteQueryOperator(
        task_id="store_leaderboard_last_7_days",
        conn_id="warehouse_db",
        sql="""
            SELECT store_id,
                   SUM(orders)::int            AS orders,
                   SUM(revenue)::float         AS revenue,
                   MAX(sale_date)::text        AS last_day
            FROM analytics.daily_sales_summary
            WHERE sale_date > CURRENT_DATE - INTERVAL '7 days'
            GROUP BY store_id
            ORDER BY revenue DESC
        """,
    )

    @task
    def render_report(rows: list) -> str:
        from tabulate import tabulate   # import heavy libs INSIDE tasks, not at top level

        table = tabulate(rows, headers=["store", "orders", "revenue", "last day"], floatfmt=",.2f")
        print(table)
        return table

    @task
    def show_trigger(**context):
        # Which asset event(s) caused this run?
        for asset, events in context["triggering_asset_events"].items():
            for e in events:
                print(f"Triggered by {asset} from {e.source_dag_id}.{e.source_task_id} ({e.source_run_id})")

    render_report(leaderboard.output) >> show_trigger()
