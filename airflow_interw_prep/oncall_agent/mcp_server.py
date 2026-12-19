"""
MCP server exposing Airflow on-call tools, backed by the Airflow REST API and the warehouse DB.

Run standalone (stdio):   python -m oncall_agent.mcp_server
Any MCP client can use it (the LangGraph agent, Claude Code, Claude Desktop...).

Read-only tools: list_failed_tasks, get_task_logs, get_dag_source, get_run_history,
                 check_table_freshness, get_task_state
Write tool:      clear_and_retry_task  (marked destructive; the agent only calls it after
                 its own retry policy AND a human approval allow it)
"""
import json
import re

import psycopg
from mcp.server.mcpserver import MCPServer
from mcp.types import ToolAnnotations

from oncall_agent import config
from oncall_agent.airflow_client import AirflowClient, render_log

server = MCPServer(
    "airflow-oncall",
    instructions="Tools to investigate failed Airflow tasks: logs, DAG source, run history, "
                 "warehouse freshness, and (destructive) clearing a task so it re-runs.",
)
af = AirflowClient()
READ_ONLY = ToolAnnotations(readOnlyHint=True, openWorldHint=False)


def _out_of_scope(dag_id: str) -> str | None:
    """Errors are returned as text (not raised) so the agent can read why and adjust."""
    if not dag_id.startswith(config.DAG_PREFIX):
        return f"ERROR: only DAGs starting with '{config.DAG_PREFIX}' are in scope, got {dag_id!r}"
    return None


@server.tool(annotations=READ_ONLY)
def list_failed_tasks(limit: int = 50) -> str:
    """List failed task instances of the on-call DAGs, newest first (dag_id, run_id, task_id, try_number, end_date)."""
    rows = af.failed_task_instances(limit=limit)
    return json.dumps([{k: t.get(k) for k in ("dag_id", "dag_run_id", "task_id", "try_number", "end_date", "operator")}
                       for t in rows], indent=1)


@server.tool(annotations=READ_ONLY)
def get_task_logs(dag_id: str, run_id: str, task_id: str, try_number: int = 0, max_lines: int = 150) -> str:
    """Read a task instance's log, including the exception and traceback. try_number=0 means the latest attempt."""
    if err := _out_of_scope(dag_id):
        return err
    ti = af.task_instance(dag_id, run_id, task_id)
    attempt = try_number or ti["try_number"]
    header = (f"task {dag_id}.{task_id} run={run_id} attempt={attempt}/{ti['try_number']} "
              f"state={ti['state']} operator={ti.get('operator')} duration={ti.get('duration')}s\n")
    return header + render_log(af.task_log_events(dag_id, run_id, task_id, attempt), max_lines=max_lines)


@server.tool(annotations=READ_ONLY)
def get_dag_source(dag_id: str) -> str:
    """Return the Python source code of a DAG file."""
    if err := _out_of_scope(dag_id):
        return err
    return af.dag_source(dag_id)


@server.tool(annotations=READ_ONLY)
def get_run_history(dag_id: str, limit: int = 10) -> str:
    """Recent runs of a DAG with their state, duration and which tasks failed. Shows whether a failure is new or recurring."""
    if err := _out_of_scope(dag_id):
        return err
    out = []
    for r in af.dag_runs(dag_id, limit=limit):
        failed = [t["task_id"] for t in af.task_instances_for_run(dag_id, r["dag_run_id"])
                  if t["state"] in ("failed", "upstream_failed")]
        out.append({"run_id": r["dag_run_id"], "state": r["state"], "run_after": r["run_after"],
                    "duration_s": r.get("duration"), "failed_tasks": failed})
    return json.dumps(out, indent=1)


@server.tool(annotations=READ_ONLY)
def check_table_freshness(table: str) -> str:
    """Row count and freshness of a warehouse table in the `oncall` schema (e.g. oncall.vendor_orders):
    total rows, latest loaded_at, minutes since the last load, rows loaded in the last 24h."""
    if not re.fullmatch(r"oncall\.[a-z_][a-z0-9_]*", table):
        return "ERROR: table must look like oncall.<name> (letters, digits, underscores)"
    with psycopg.connect(config.WAREHOUSE_DSN) as conn:
        exists = conn.execute("SELECT to_regclass(%s) IS NOT NULL", (table,)).fetchone()[0]
        if not exists:
            return json.dumps({"table": table, "exists": False})
        total, latest, minutes, last24 = conn.execute(
            f"SELECT count(*), max(loaded_at), round(extract(epoch FROM now() - max(loaded_at)) / 60), "
            f"count(*) FILTER (WHERE loaded_at > now() - interval '24 hours') FROM {table}"
        ).fetchone()
    return json.dumps({"table": table, "exists": True, "rows": total,
                       "latest_loaded_at": str(latest) if latest else None,
                       "minutes_since_last_load": float(minutes) if minutes is not None else None,
                       "rows_last_24h": last24})


@server.tool(annotations=READ_ONLY)
def get_task_state(dag_id: str, run_id: str, task_id: str) -> str:
    """Current state and attempt number of one task instance."""
    if err := _out_of_scope(dag_id):
        return err
    ti = af.task_instance(dag_id, run_id, task_id)
    return json.dumps({"state": ti["state"], "try_number": ti["try_number"], "end_date": ti.get("end_date")})


@server.tool(annotations=ToolAnnotations(destructiveHint=True, idempotentHint=False, openWorldHint=False))
def clear_and_retry_task(dag_id: str, run_id: str, task_id: str, reason: str) -> str:
    """Clear a FAILED task instance (and its downstream tasks) so Airflow re-runs it.
    Only for transient failures. `reason` is stored as a note on the task instance."""
    if err := _out_of_scope(dag_id):
        return err
    before = af.task_instance(dag_id, run_id, task_id)
    if before["state"] != "failed":
        return json.dumps({"cleared": False, "why": f"task state is {before['state']!r}, not 'failed'"})
    af.clear_task(dag_id, run_id, task_id, note=f"[oncall-agent] {reason}")
    return json.dumps({"cleared": True, "previous_try_number": before["try_number"]})


if __name__ == "__main__":
    server.run("stdio")
