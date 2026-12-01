import logging

log = logging.getLogger(__name__)


def notify_failure(context):
    """Called by Airflow when a task fails after all retries.
    context is a dict with details of the DAG, task and run."""
    ti = context["task_instance"]
    log.error(
        "FAILED | DAG=%s | task=%s | run date=%s",
        ti.dag_id,
        ti.task_id,
        context["ds"],     # run date (YYYY-MM-DD)
    )
