"""
Slack notification helper used by all three DAGs.

If SLACK_WEBHOOK_URL is empty or the request fails for any reason, the function
logs a warning and returns — it never raises an exception, so the DAG task that
called it continues normally without failing.
"""
import logging
import urllib.request
import urllib.error
import json

from config import SLACK_WEBHOOK_URL, SLACK_CHANNEL

logger = logging.getLogger(__name__)


def notify_slack(message: str, context: dict = None) -> None:
    """
    Send a message to the configured Slack channel.

    If SLACK_WEBHOOK_URL is empty or the request fails, the error is logged
    and the function returns silently — the pipeline is never interrupted.

    Parameters
    ----------
    message : str
        The text to post to Slack. Supports Slack markdown.

    context : dict, optional
        Airflow task context. When provided, the DAG name, task ID, and
        execution date are appended to the message automatically.
    """
    if not SLACK_WEBHOOK_URL:
        logger.warning(
            "Slack webhook not configured (SLACK_WEBHOOK_URL is empty). "
            "Skipping notification: %s", message
        )
        return

    if context:
        dag_id   = context.get("dag").dag_id if context.get("dag") else "unknown"
        task_id  = context.get("task_instance").task_id if context.get("task_instance") else "unknown"
        exec_dt  = str(context.get("execution_date", ""))[:19]
        message  = f"{message}\n\n*DAG:* `{dag_id}` | *Task:* `{task_id}` | *Run:* `{exec_dt}`"

    payload = {
        "text":    message,
        "channel": SLACK_CHANNEL or "#general",
    }

    try:
        data = json.dumps(payload).encode("utf-8")
        req  = urllib.request.Request(
            SLACK_WEBHOOK_URL,
            data=data,
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            if resp.status != 200:
                logger.warning("Slack returned non-200 status: %s", resp.status)

    except urllib.error.URLError as exc:
        logger.warning("Slack notification failed (URL error): %s", exc)
    except Exception as exc:
        logger.warning("Slack notification failed (unexpected error): %s", exc)


def on_failure_callback(context: dict) -> None:
    """
    Airflow on_failure_callback — called automatically when any task fails.

    Sends a Slack alert with the task name and exception. Safe to attach to
    any task: if Slack is not configured the callback logs and returns.

    Parameters
    ----------
    context : dict
        Airflow task context injected automatically by the scheduler.
    """
    exception = context.get("exception", "No exception details available")
    dag_id    = context["dag"].dag_id if context.get("dag") else "unknown"
    task_id   = context["task_instance"].task_id if context.get("task_instance") else "unknown"

    message = (
        f":red_circle: *Pipeline failure*\n"
        f"*DAG:* `{dag_id}`\n"
        f"*Task:* `{task_id}`\n"
        f"*Error:* ```{str(exception)[:500]}```"
    )

    notify_slack(message, context=context)
