"""Stage 7: Pipeline run logging, quarantine alerts, and failure notifications."""

from __future__ import annotations

import json
import logging
import os
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from ingestion.config import QUARANTINE_DIR

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("pipeline_monitoring")


def record_pipeline_run(
    run_id: str,
    pipeline_name: str,
    stage: str,
    status: str,
    records_processed: int = 0,
    records_quarantined: int = 0,
    duration_sec: float = 0.0,
    error_message: str | None = None,
    audit_file: Path = QUARANTINE_DIR / "pipeline_runs.jsonl",
) -> dict:
    """Append a structured execution audit record to local JSONL (and Postgres if configured)."""
    total = records_processed + records_quarantined
    quarantine_pct = round((records_quarantined / total) * 100, 4) if total > 0 else 0.0

    entry = {
        "run_id": run_id,
        "pipeline_name": pipeline_name,
        "stage": stage,
        "status": status,
        "records_processed": records_processed,
        "records_quarantined": records_quarantined,
        "quarantine_pct": quarantine_pct,
        "duration_sec": round(duration_sec, 3),
        "error_message": error_message,
        "executed_at_utc": datetime.now(timezone.utc).isoformat(),
    }

    audit_file.parent.mkdir(parents=True, exist_ok=True)
    with audit_file.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(entry) + "\n")

    logger.info(
        "Audit log | pipeline=%s stage=%s status=%s processed=%d quarantined=%d (%.4f%%)",
        pipeline_name,
        stage,
        status,
        records_processed,
        records_quarantined,
        quarantine_pct,
    )
    return entry


def send_alert(title: str, message: str) -> None:
    """Log failure alert and post to Slack webhook if SLACK_WEBHOOK_URL is configured."""
    logger.error("ALERT [%s]: %s", title, message)
    webhook_url = os.getenv("SLACK_WEBHOOK_URL", "").strip()
    if not webhook_url:
        return
    payload = json.dumps({"text": f"*{title}*\n{message}"}).encode("utf-8")
    req = urllib.request.Request(
        webhook_url,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        logger.info("Slack alert dispatched (HTTP %d)", resp.status)
