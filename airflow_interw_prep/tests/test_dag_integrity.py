"""DAG integrity tests — the first thing to put in CI for any Airflow repo.

Run inside the containers:
    docker compose run --rm airflow-cli python -m pytest -q /opt/airflow/tests
"""
import pytest
from airflow.dag_processing.dagbag import DagBag

EXPECTED_DAGS = {
    "01_basics_operators",
    "02_taskflow_basics",
    "retail_sales_pipeline",
    "sales_report_consumer",
    "api_to_s3_lake",
}


@pytest.fixture(scope="session")
def dagbag():
    return DagBag(dag_folder="/opt/airflow/dags")


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}, f"Import errors: {dagbag.import_errors}"


def test_expected_dags_present(dagbag):
    assert EXPECTED_DAGS <= set(dagbag.dag_ids)


@pytest.mark.parametrize("dag_id", sorted(EXPECTED_DAGS))
def test_dags_have_tags(dagbag, dag_id):
    # Cycles are reported by DagBag as import errors, so test_no_import_errors covers them.
    assert dagbag.get_dag(dag_id).tags, f"{dag_id} should have tags"


def test_pipeline_structure(dagbag):
    dag = dagbag.get_dag("retail_sales_pipeline")
    assert dag.max_active_runs == 1
    assert dag.catchup is False
    branch = dag.get_task("has_rows_to_load")
    assert {"load.load_to_staging", "skip_load"} <= branch.downstream_task_ids
    assert dag.get_task("archive_raw_files").trigger_rule == "none_failed_min_one_success"
    assert dag.get_task("watcher").trigger_rule == "one_failed"
