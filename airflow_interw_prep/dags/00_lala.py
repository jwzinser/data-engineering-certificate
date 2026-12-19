from datetime import datetime
from airflow.sdk import DAG, task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator

def transform(ti, **_):
    raw = ti.xcom_pull(task_ids="extract")        # BashOperator pushed its last stdout line
    return int(raw) * 2

with DAG(dag_id="flavor_classic", start_date=datetime(2026, 1, 1),
         schedule="@daily", catchup=False) as dag:
    extract = BashOperator(task_id="extract", bash_command="echo 21")
    double = PythonOperator(task_id="transform", python_callable=transform)
    report = BashOperator(task_id="report",
                          bash_command="echo result={{ ti.xcom_pull(task_ids='transform') }}")

    @task
    def nn():
        print("lalala")

    # Save the transform result to the warehouse DB (connection "warehouse_db").
    # ON CONFLICT (run_id) = upsert: re-running this task for the same run UPDATES
    # its row instead of inserting a duplicate -> idempotent.
    # run_id / dag_run.run_after are used instead of {{ ds }} because manual runs
    # in Airflow 3 have no logical date.
    save_result = SQLExecuteQueryOperator(
        task_id="save_result",
        conn_id="warehouse_db",
        sql="""
            CREATE TABLE IF NOT EXISTS public.lala_results (
                run_id     TEXT PRIMARY KEY,
                run_after  TIMESTAMPTZ,
                result     INTEGER,
                saved_at   TIMESTAMPTZ DEFAULT now(),
                times_saved INTEGER DEFAULT 1
            );
            INSERT INTO public.lala_results (run_id, run_after, result)
            VALUES ('{{ run_id }}', '{{ dag_run.run_after }}', {{ ti.xcom_pull(task_ids='transform') }})
            ON CONFLICT (run_id) DO UPDATE SET
                result      = EXCLUDED.result,
                saved_at    = now(),
                times_saved = lala_results.times_saved + 1;
        """,
        split_statements=True,
    )

    # A list fans out: transform -> report AND transform -> save_result (run in parallel).
    extract >> double >> [report, save_result]
    report >> nn()
