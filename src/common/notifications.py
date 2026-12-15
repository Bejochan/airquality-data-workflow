"""Utilitas notifikasi Slack, Discord, log terstruktur, dan Airflow callbacks."""

import json
import logging
import os
from datetime import datetime, timezone

import requests

from src.common.config import ALERT_LOG_JSONL, METRICS_DIR, load_local_env

logger = logging.getLogger(__name__)


def _send_webhook(url, payload, channel_name):
    if not url:
        logger.info("%s webhook not configured; local alert recorded.", channel_name)
        return False
    try:
        response = requests.post(url, json=payload, timeout=10)
        response.raise_for_status()
        logger.info("%s alert delivered (HTTP %s).", channel_name, response.status_code)
        return True
    except requests.RequestException as exc:
        # Secret webhook URL intentionally omitted from error log.
        logger.warning("%s webhook failed (%s).", channel_name, type(exc).__name__)
        return False


def send_alert(message, severity="CRITICAL", metadata=None):
    """Membentuk payload Slack/Discord, mencatat JSONL lokal, dan kirim webhook."""
    load_local_env()
    timestamp = datetime.now(timezone.utc).isoformat()
    slack_payload = {
        "text": (
            f":rotating_light: *{severity} - AIR QUALITY*\n"
            f"{message}\n_Time: {timestamp}_"
        )
    }
    discord_payload = {
        "content": (f"**[{severity}] AIR QUALITY ALERT**\n{message}\nTime: {timestamp}")
    }

    delivery = {
        "slack": _send_webhook(
            os.getenv("SLACK_WEBHOOK_URL", ""), slack_payload, "Slack"
        ),
        "discord": _send_webhook(
            os.getenv("DISCORD_WEBHOOK_URL", ""), discord_payload, "Discord"
        ),
    }

    METRICS_DIR.mkdir(parents=True, exist_ok=True)
    record = {
        "timestamp_utc": timestamp,
        "severity": severity,
        "message": message,
        "delivery": delivery,
        "metadata": metadata or {},
    }
    with ALERT_LOG_JSONL.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(record, ensure_ascii=False) + "\n")
    return record


def task_retry_callback(context):
    """Dipanggil Airflow saat task masuk status up_for_retry."""
    ti = context.get("ti")
    dag_id = getattr(ti, "dag_id", "airquality_end_to_end_pipeline")
    task_id = getattr(ti, "task_id", "unknown_task")
    run_id = getattr(ti, "run_id", "unknown_run")
    send_alert(
        f"DAG: `{dag_id}`\nTask `{task_id}` memasuki tahap retry.\nRun: `{run_id}`",
        severity="WARNING",
        metadata={"event": "task_retry", "task_id": task_id, "run_id": run_id},
    )


def task_failure_callback(context):
    """Dipanggil Airflow saat seluruh retry habis dan task berstatus failed."""
    ti = context.get("ti")
    exc = context.get("exception")
    dag_id = getattr(ti, "dag_id", "airquality_end_to_end_pipeline")
    task_id = getattr(ti, "task_id", "unknown_task")
    run_id = getattr(ti, "run_id", "unknown_run")
    send_alert(
        (
            f"DAG: `{dag_id}`\nTask: `{task_id}`\nRun: `{run_id}`\n"
            f"Error: `{str(exc)[:300]}`"
        ),
        severity="CRITICAL",
        metadata={"event": "task_failure", "task_id": task_id, "run_id": run_id},
    )


def dag_failure_callback(context):
    """Dipanggil Airflow pada level DAG saat DAG run gagal."""
    dag_run = context.get("dag_run")
    logger.error(
        "DAG run failed: dag_id=%s run_id=%s",
        getattr(dag_run, "dag_id", "unknown"),
        getattr(dag_run, "run_id", "unknown"),
    )
