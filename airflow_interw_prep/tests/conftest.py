import sys

# Airflow adds the DAGs folder to sys.path when it parses DAGs, which is what
# lets DAG files do `from common.assets import ...`. Do the same for pytest.
sys.path.insert(0, "/opt/airflow/dags")
