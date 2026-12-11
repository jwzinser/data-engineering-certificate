"""
02_taskflow_basics — the same ideas, written with the TaskFlow API.

TaskFlow (@dag / @task) is the modern way to write Python-heavy DAGs:
  * return values become XComs automatically,
  * passing one task's output into another creates the dependency for you,
  * @task.bash / @task.branch etc. exist for other operator types.
"""
from datetime import datetime

from airflow.sdk import dag, task


@dag(
    dag_id="02_taskflow_basics",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["interview-prep", "basics", "taskflow"],
    doc_md=__doc__,
)
def taskflow_basics():

    @task
    def extract() -> list[int]:
        return [3, 1, 4, 1, 5, 9, 2, 6]

    @task
    def double(n: int) -> int:          # will be MAPPED: one task instance per element
        return n * 2

    @task
    def total(values: list[int]) -> int:
        result = sum(values)
        print(f"Total = {result}")
        return result

    @task.bash
    def announce(result: int) -> str:
        # @task.bash: the function RETURNS the bash command to run.
        return f'echo "The pipeline computed {result}"'

    doubled = double.expand(n=extract())   # dynamic task mapping
    announce(total(doubled))               # deps inferred: extract >> double >> total >> announce


taskflow_basics()
