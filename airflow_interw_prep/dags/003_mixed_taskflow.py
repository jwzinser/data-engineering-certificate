"""Mixed style: a classic BashOperator feeding a TaskFlow @task through .output."""
from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, task

with DAG(dag_id="flavor_mixed", start_date=datetime(2026, 1, 1), schedule=None) as dag:
    extract = BashOperator(task_id="extract", bash_command="echo 21")

    @task
    def extract_task():
        return "21"

    @task
    def transform(raw: str) -> int:
        return int(raw) * 2                        # Bash XComs are strings

    transform(extract.output)    
    transform(extract_task)                  # .output = XComArg; also sets extract >> transform
