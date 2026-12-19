"""
08_secrets_backend: use Connections and Variables that live in HashiCorp Vault.

Nothing here is defined in Airflow: not in the UI, not in the metadata DB, not as an
AIRFLOW_CONN_* env var. They live in Vault (seeded by the vault-init container):

    secret/airflow/connections/vault_warehouse   -> conn_type, host, login, password, ...
    secret/airflow/variables/report_owner        -> value=data-platform-team
    secret/airflow/variables/demo_precedence     -> value=from-vault
                                                   (ALSO set as env var AIRFLOW_VAR_DEMO_PRECEDENCE=from-env-var)

The DAG code is identical to code using DB/env connections: conn_id and Variable.get()
don't care WHERE the secret is stored. That's the point of a secrets backend: change
storage by configuration, not by code.

Lookup order (first match wins): secrets backend (Vault) -> env vars -> metadata DB.
"""
from datetime import datetime

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import DAG, BaseHook, Variable, task

with DAG(
    dag_id="secrets_backend_demo",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["learning", "secrets"],
    doc_md=__doc__,
) as dag:

    @task
    def show_secrets():
        # ---- CONCEPT: same API as always; Airflow resolves it through the secrets backend.
        conn = BaseHook.get_connection("vault_warehouse")
        print(f"connection vault_warehouse: type={conn.conn_type} host={conn.host} "
              f"port={conn.port} schema={conn.schema} login={conn.login} "
              f"password={'*' * len(conn.password or '')}")   # never print real secrets
        print("variable report_owner     :", Variable.get("report_owner"))
        # Defined in Vault AND as an env var: the secrets backend is checked first.
        print("variable demo_precedence  :", Variable.get("demo_precedence"))
        # Not in Vault -> falls through to the env var AIRFLOW_VAR_LAKE_BUCKET.
        print("variable lake_bucket      :", Variable.get("lake_bucket"))

    # An operator using the Vault connection: just a conn_id, like any other.
    query_with_vault_conn = SQLExecuteQueryOperator(
        task_id="query_with_vault_conn",
        conn_id="vault_warehouse",
        sql="SELECT current_database() AS db, current_user AS usr, "
            "'{{ var.value.report_owner }}' AS owner_from_vault",   # Jinja reads Vault too
        show_return_value_in_logs=True,
    )

    show_secrets() >> query_with_vault_conn
