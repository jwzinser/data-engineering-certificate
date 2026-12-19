"""Settings for the on-call agent. Everything runs on the host and talks to the Docker stack.

Ports default to the values in the project's .env (AIRFLOW_PORT, POSTGRES_PORT), so the
agent follows whatever ports the stack was started with.
"""
import os
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent.parent
AGENT_DIR = Path(__file__).resolve().parent


def _dotenv() -> dict[str, str]:
    env = {}
    path = PROJECT_DIR / ".env"
    if path.exists():
        for line in path.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip()
    return env


_ENV = _dotenv()

AIRFLOW_URL = os.environ.get("ONCALL_AIRFLOW_URL", f"http://localhost:{_ENV.get('AIRFLOW_PORT', '8080')}")
AIRFLOW_USER = os.environ.get("ONCALL_AIRFLOW_USER", "airflow")
AIRFLOW_PASSWORD = os.environ.get("ONCALL_AIRFLOW_PASSWORD", "airflow")
WAREHOUSE_DSN = os.environ.get(
    "ONCALL_WAREHOUSE_DSN",
    f"postgresql://airflow:airflow@localhost:{_ENV.get('POSTGRES_PORT', '5433')}/warehouse",
)
FAKE_API_URL = os.environ.get("ONCALL_FAKE_API_URL", f"http://localhost:{_ENV.get('FAKE_API_PORT', '8008')}")

DATA_DIR = PROJECT_DIR / "data" / "oncall"          # mounted at /opt/airflow/data/oncall in the containers
NOTES_DIR = AGENT_DIR / "notes"                      # diagnosis notes written by the agent
STATE_DIR = AGENT_DIR / "state"                      # LangGraph checkpoints (SQLite)
EVALS_DIR = AGENT_DIR / "evals"

DAG_PREFIX = "oncall_"                               # the agent only looks at these DAGs
MODEL = os.environ.get("ONCALL_MODEL", "claude-opus-5-5")
MAX_AGENT_RETRIES = int(os.environ.get("ONCALL_MAX_RETRIES", "2"))
