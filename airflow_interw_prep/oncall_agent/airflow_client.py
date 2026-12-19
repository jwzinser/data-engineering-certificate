"""Thin client for the Airflow 3 REST API (/api/v2) used by the MCP server and the eval scripts."""
import time

import httpx

from oncall_agent import config

TERMINAL = {"success", "failed", "upstream_failed", "skipped", "removed"}


class AirflowClient:
    def __init__(self, base_url: str = config.AIRFLOW_URL):
        self.base_url = base_url.rstrip("/")
        self._token: str | None = None
        self._token_at = 0.0
        self.http = httpx.Client(base_url=self.base_url, timeout=30)

    # ---- auth: JWT from /auth/token, refreshed every 10 minutes --------------
    def _headers(self) -> dict:
        if not self._token or time.time() - self._token_at > 600:
            r = self.http.post("/auth/token", json={"username": config.AIRFLOW_USER,
                                                    "password": config.AIRFLOW_PASSWORD})
            r.raise_for_status()
            self._token, self._token_at = r.json()["access_token"], time.time()
        return {"Authorization": f"Bearer {self._token}"}

    def _get(self, path: str, **params):
        r = self.http.get(path, params=params, headers=self._headers())
        r.raise_for_status()
        return r.json()

    def _send(self, method: str, path: str, body: dict):
        r = self.http.request(method, path, json=body, headers=self._headers())
        r.raise_for_status()
        return r.json()

    # ---- reads ---------------------------------------------------------------
    def failed_task_instances(self, dag_prefix: str = config.DAG_PREFIX, limit: int = 100) -> list[dict]:
        data = self._get("/api/v2/dags/~/dagRuns/~/taskInstances", state="failed",
                         limit=limit, order_by="-end_date")
        return [t for t in data["task_instances"] if t["dag_id"].startswith(dag_prefix)]

    def task_instance(self, dag_id: str, run_id: str, task_id: str) -> dict:
        return self._get(f"/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}")

    def task_instances_for_run(self, dag_id: str, run_id: str) -> list[dict]:
        return self._get(f"/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances")["task_instances"]

    def dag_runs(self, dag_id: str, limit: int = 10) -> list[dict]:
        return self._get(f"/api/v2/dags/{dag_id}/dagRuns", limit=limit, order_by="-run_after")["dag_runs"]

    def dag_run(self, dag_id: str, run_id: str) -> dict:
        return self._get(f"/api/v2/dags/{dag_id}/dagRuns/{run_id}")

    def dag_source(self, dag_id: str) -> str:
        return self._get(f"/api/v2/dagSources/{dag_id}")["content"]

    def task_log_events(self, dag_id: str, run_id: str, task_id: str, try_number: int) -> list[dict]:
        r = self.http.get(
            f"/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/logs/{try_number}",
            params={"full_content": "true"},
            headers={**self._headers(), "Accept": "application/json"},
        )
        r.raise_for_status()
        return r.json()["content"]

    # ---- writes --------------------------------------------------------------
    def clear_task(self, dag_id: str, run_id: str, task_id: str, note: str) -> dict:
        """Clear (= re-run) one failed task instance and its downstream tasks."""
        return self._send("POST", f"/api/v2/dags/{dag_id}/clearTaskInstances", {
            "dry_run": False,
            "dag_run_id": run_id,
            "task_ids": [task_id],
            "only_failed": True,          # never re-run something that succeeded
            "include_downstream": True,
            "reset_dag_runs": True,
            "note": note[:1000],
        })

    def trigger(self, dag_id: str, run_id: str, conf: dict | None = None) -> dict:
        return self._send("POST", f"/api/v2/dags/{dag_id}/dagRuns",
                          {"dag_run_id": run_id, "logical_date": None, "conf": conf or {}})

    def set_paused(self, dag_id: str, paused: bool) -> dict:
        return self._send("PATCH", f"/api/v2/dags/{dag_id}", {"is_paused": paused})

    def wait_for_task(self, dag_id: str, run_id: str, task_id: str, timeout: float = 240) -> str:
        """Poll until the task reaches a terminal state (or the timeout); returns the state."""
        deadline = time.time() + timeout
        state = None
        while time.time() < deadline:
            state = self.task_instance(dag_id, run_id, task_id)["state"]
            if state in TERMINAL:
                return state
            time.sleep(3)
        return state or "unknown"


def render_log(events: list[dict], max_lines: int = 150) -> str:
    """Turn Airflow 3's structured log events into readable text, tracebacks included."""
    lines = []
    for e in events:
        ts = (e.get("timestamp") or "")[11:19]
        level = (e.get("level") or "").upper()
        lines.append(f"{ts} {level:<7} {e.get('event', '')}")
        for exc in e.get("error_detail") or []:
            frames = exc.get("frames") or []
            # keep user code (DAG files) plus the innermost frames; drop Airflow plumbing
            keep = [f for f in frames if "/site-packages/airflow/" not in f.get("filename", "")] or frames[-3:]
            lines.append("  Traceback (most recent call last):" + (" [cause]" if exc.get("is_cause") else ""))
            for f in keep[-8:]:
                lines.append(f'    File "{f.get("filename")}", line {f.get("lineno")}, in {f.get("name")}')
                if f.get("line"):
                    lines.append(f"      {f['line']}")
            lines.append(f"  {exc.get('exc_type')}: {exc.get('exc_value')}")
    if len(lines) > max_lines:
        lines = [f"... ({len(lines) - max_lines} earlier lines omitted; raise max_lines to see them)"] + lines[-max_lines:]
    return "\n".join(lines)
