"""
01_basics_operators — start here.

The three classic operators side by side, in the classic (non-TaskFlow) style:
    BashOperator -> PythonOperator -> SQLExecuteQueryOperator
plus how XCom moves a small value from one task to the next.

Trigger it manually from the UI (it has no schedule).
"""
from datetime import datetime

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG


def square_it(ti, **_):
    # Pull what the Bash task printed last (BashOperator pushes its last stdout line).
    number = int(ti.xcom_pull(task_ids="pick_a_number"))
    result = number * number
    print(f"{number} squared is {result}")
    return result  # pushed to XCom as "return_value"


with DAG(
    dag_id="01_basics_operators",
    start_date=datetime(2026, 12, 1),
    schedule=None,          # only manual / API triggers
    catchup=False,
    tags=["interview-prep", "basics"],
    doc_md=__doc__,
) as dag:
    pick_a_number = BashOperator(
        task_id="pick_a_number",
        # NOTE (Airflow 3): manual runs have NO logical date by default, so {{ ds }}
        # is undefined here. run_id / dag_run.run_after are always available.
        bash_command="echo 'run {{ run_id }} started after {{ dag_run.run_after }}'; echo $(( RANDOM % 10 + 1 ))",
    )

    square = PythonOperator(task_id="square_it", python_callable=square_it)

    store_result = SQLExecuteQueryOperator(
        task_id="store_result",
        conn_id="warehouse_db",
        sql="""
            CREATE TABLE IF NOT EXISTS public.basics_results (
                run_id TEXT PRIMARY KEY, value INT, created_at TIMESTAMPTZ DEFAULT now()
            );
            INSERT INTO public.basics_results (run_id, value)
            VALUES ('{{ run_id }}', {{ ti.xcom_pull(task_ids='square_it') }})
            ON CONFLICT (run_id) DO UPDATE SET value = EXCLUDED.value;
        """,
        split_statements=True,
    )

    pick_a_number >> square >> store_result
