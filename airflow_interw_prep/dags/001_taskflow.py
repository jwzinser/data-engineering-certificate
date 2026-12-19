from datetime import datetime
from airflow.sdk import dag, task

@dag(start_date=datetime(2026, 1, 1), schedule="@daily", catchup=False)
def flavor_taskflow():

    @task
    def extract() -> int:
        return 21

    @task
    def transform(x: int) -> int:
        return x * 2

    @task.bash
    def report(result: int) -> str:
        return f"echo result={result}"            # @task.bash returns the command to run

    #len(extract())
    report(transform(extract()))                   # extract -> transform -> report, no >> needed

flavor_taskflow()                                  # required: this call creates the DAG