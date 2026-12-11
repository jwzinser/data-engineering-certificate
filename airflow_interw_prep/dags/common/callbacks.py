"""Callbacks: functions Airflow calls on task/DAG state changes.

In real life these post to Slack/PagerDuty/Teams. Here they just log.
"""
import logging

log = logging.getLogger(__name__)


def notify_failure(context):
    ti = context["ti"]
    log.error(
        "TASK FAILED | dag=%s task=%s run=%s try=%s | error=%s",
        ti.dag_id,
        ti.task_id,
        context["run_id"],
        ti.try_number,
        context.get("exception"),
    )


def notify_success(context):
    log.info("DAG run %s finished OK", context["run_id"])
