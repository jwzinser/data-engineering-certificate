"""
06_branch_join: why a join after a branch gets SKIPPED, and the trigger rule that fixes it.

    count_rows -> branch -> load      ─┐
                        -> skip_load ─┴-> join_default  (all_success, the default)        -> SKIPPED
                                       ├-> join          (none_failed_min_one_success)     -> runs
                                       └-> join_always   (all_done)                        -> runs, even on failure

branch looks at the row count and picks ONE path: load if there are new rows, skip_load if
there are none. The path it doesn't pick gets the state "skipped". The join should run after
either path, e.g. to send a "pipeline finished" message.

Why does join get skipped?
  1. A task's trigger_rule decides when it may run, based on the states of its upstreams.
     The DEFAULT is all_success: "run only if EVERY upstream task succeeded".
  2. On a zero-row day, branch skips load. join has two upstreams: skip_load = success,
     load = skipped. "skipped" is not "success", so all_success can never be satisfied.
  3. Airflow doesn't leave join waiting forever: under all_success a skipped upstream
     PROPAGATES the skip, so join (and everything after it) is skipped too.

Fix: trigger_rule="none_failed_min_one_success" on join
  "run if no upstream failed and at least one succeeded" -> the skipped path no longer
  blocks it, but a FAILED load still stops it (state upstream_failed).

If join must run NO MATTER WHAT (notification, cleanup, releasing a lock), use
trigger_rule="all_done": it runs once every upstream is finished in any state.

Trigger with conf to control the row count:
  airflow dags trigger branch_join_demo --conf '{"rows": 0}'                   # zero-row day
  airflow dags trigger branch_join_demo --conf '{"rows": 120}'                 # normal day
  airflow dags trigger branch_join_demo --conf '{"rows": 120, "fail": true}'   # load fails
"""
from datetime import datetime

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, Param, task

with DAG(
    dag_id="branch_join_demo",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    params={
        "rows": Param(0, type="integer", minimum=0, description="New rows found today"),
        "fail": Param(False, type="boolean", description="Make load fail, to compare the joins"),
    },
    tags=["learning", "branching", "trigger-rules"],
    doc_md=__doc__,
) as dag:

    @task
    def count_rows(params=None) -> int:
        n = params["rows"]                  # stand-in for SELECT count(*) ... WHERE new
        print(f"new rows today: {n}")
        return n

    # ---- CONCEPT: @task.branch returns the task_id(s) to run next; every OTHER direct
    # downstream task of the branch is marked SKIPPED.
    @task.branch
    def branch(row_count: int) -> str:
        return "load" if row_count > 0 else "skip_load"

    @task
    def load(row_count: int, params=None):
        if params["fail"]:
            raise RuntimeError("load failed on purpose (fail=true)")
        print(f"loading {row_count} rows")

    skip_load = EmptyOperator(task_id="skip_load")

    # Default trigger rule (all_success): gets SKIPPED whenever one path was skipped.
    join_default = EmptyOperator(task_id="join_default")

    # ---- CONCEPT: the fix for a join after a branch.
    join = EmptyOperator(task_id="join", trigger_rule="none_failed_min_one_success")

    # ---- CONCEPT: "always run" (notifications, cleanup): all_done.
    join_always = EmptyOperator(task_id="join_always", trigger_rule="all_done")

    @task
    def notify_finished():
        print("pipeline finished")          # e.g. Slack/email message

    rows = count_rows()
    chosen = branch(rows)
    paths = [load(rows), skip_load]

    chosen >> paths
    paths >> join_default
    paths >> join >> notify_finished()
    paths >> join_always
