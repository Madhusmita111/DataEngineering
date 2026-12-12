"""Stage 5B: Consume streaming order events from local spool or AWS Kinesis."""

from __future__ import annotations

import argparse
import json
import logging
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

import boto3
import pandas as pd
from botocore.config import Config
from botocore.exceptions import ClientError

from ingestion.config import BRONZE_STREAM_DIR, QUARANTINE_DIR, SILVER_DIR, AwsSettings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("kinesis_consumer")

REQUIRED_FIELDS = {"order_id", "customer_id", "payment_total_brl", "order_status", "event_timestamp"}


def validate_event(event: dict) -> tuple[bool, str | None]:
    """Validate incoming streaming order event schema and constraints."""
    missing = [field for field in REQUIRED_FIELDS if not event.get(field)]
    if missing:
        return False, f"missing_fields:{','.join(sorted(missing))}"
    if float(event["payment_total_brl"]) <= 0:
        return False, "non_positive_payment"
    if not str(event["order_id"]).startswith("stream_"):
        return False, "invalid_stream_order_prefix"
    return True, None


def _persist_events(
    raw_lines: list[str],
    event_date: str,
    bronze_archive_dir: Path,
    silver_stream_dir: Path,
    quarantine_stream_dir: Path,
) -> dict[str, int]:
    """Archive Bronze JSONL, validate rows, and write Silver/Quarantine Parquet."""
    valid_records: list[dict] = []
    quarantine_records: list[dict] = []

    for line in raw_lines:
        stripped = line.strip()
        if not stripped:
            continue
        try:
            payload = json.loads(stripped)
        except json.JSONDecodeError as exc:
            quarantine_records.append(
                {
                    "raw_payload": stripped,
                    "quarantine_reason": f"malformed_json:{exc.msg}",
                    "quarantined_at": datetime.now(timezone.utc).isoformat(),
                }
            )
            continue

        is_valid, reason = validate_event(payload)
        if is_valid:
            valid_records.append(payload)
        else:
            payload["quarantine_reason"] = reason
            payload["quarantined_at"] = datetime.now(timezone.utc).isoformat()
            quarantine_records.append(payload)

    if valid_records:
        silver_out = silver_stream_dir / f"event_date={event_date}"
        silver_out.mkdir(parents=True, exist_ok=True)
        ts_slug = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f")
        pd.DataFrame(valid_records).to_parquet(silver_out / f"part-{ts_slug}.parquet", index=False)

    if quarantine_records:
        quar_out = quarantine_stream_dir / f"run_date={event_date}"
        quar_out.mkdir(parents=True, exist_ok=True)
        ts_slug = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f")
        pd.DataFrame(quarantine_records).to_parquet(quar_out / f"quar-{ts_slug}.parquet", index=False)

    bronze_archive_dir.mkdir(parents=True, exist_ok=True)
    logger.info(
        "Persisted streaming micro-batch | valid=%d | quarantined=%d",
        len(valid_records),
        len(quarantine_records),
    )
    return {"valid": len(valid_records), "quarantined": len(quarantine_records)}


def consume_local_spool(
    event_date: str | None = None,
    bronze_stream_dir: Path = BRONZE_STREAM_DIR,
    silver_dir: Path = SILVER_DIR,
    quarantine_dir: Path = QUARANTINE_DIR,
) -> dict[str, int]:
    """Process all incoming JSONL files from local spool and archive them to Bronze."""
    target_date = event_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    incoming_dir = bronze_stream_dir / "incoming"
    archive_dir = bronze_stream_dir / f"event_date={target_date}"

    if not incoming_dir.exists():
        logger.info("No incoming spool directory found at %s", incoming_dir)
        return {"valid": 0, "quarantined": 0, "files": 0}

    files = sorted(incoming_dir.glob("*.jsonl"))
    if not files:
        logger.info("No pending JSONL files in %s", incoming_dir)
        return {"valid": 0, "quarantined": 0, "files": 0}

    all_lines: list[str] = []
    archive_dir.mkdir(parents=True, exist_ok=True)
    for file_path in files:
        all_lines.extend(file_path.read_text(encoding="utf-8").splitlines())
        shutil.move(str(file_path), str(archive_dir / file_path.name))

    counts = _persist_events(
        all_lines,
        target_date,
        archive_dir,
        silver_dir / "live_orders",
        quarantine_dir / "live_orders",
    )
    counts["files"] = len(files)
    return counts


def consume_kinesis(
    stream_name: str | None = None,
    region: str | None = None,
    max_batches: int = 5,
    bronze_stream_dir: Path = BRONZE_STREAM_DIR,
    silver_dir: Path = SILVER_DIR,
    quarantine_dir: Path = QUARANTINE_DIR,
) -> dict[str, int]:
    """Read available records from all open shards of an AWS Kinesis stream."""
    settings = AwsSettings()
    target_stream = stream_name or settings.kinesis_stream_name
    target_region = region or settings.region
    event_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    kinesis = boto3.client(
        "kinesis",
        region_name=target_region,
        config=Config(retries={"total_max_attempts": 3, "mode": "adaptive"}),
    )

    shards_resp = kinesis.list_shards(StreamName=target_stream)
    raw_lines: list[str] = []

    for shard in shards_resp.get("Shards", []):
        iterator = kinesis.get_shard_iterator(
            StreamName=target_stream,
            ShardId=shard["ShardId"],
            ShardIteratorType="TRIM_HORIZON",
        )["ShardIterator"]

        for _ in range(max_batches):
            if not iterator:
                break
            resp = kinesis.get_records(ShardIterator=iterator, Limit=500)
            records = resp.get("Records", [])
            for rec in records:
                raw_lines.append(rec["Data"].decode("utf-8"))
            iterator = resp.get("NextShardIterator")
            if not records:
                break

    if not raw_lines:
        logger.info("No records available in Kinesis stream %s", target_stream)
        return {"valid": 0, "quarantined": 0}

    archive_dir = bronze_stream_dir / f"event_date={event_date}"
    archive_dir.mkdir(parents=True, exist_ok=True)
    ts_slug = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    (archive_dir / f"kinesis_{ts_slug}.jsonl").write_text("\n".join(raw_lines) + "\n", encoding="utf-8")

    return _persist_events(
        raw_lines,
        event_date,
        archive_dir,
        silver_dir / "live_orders",
        quarantine_dir / "live_orders",
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Consume streaming order events.")
    parser.add_argument("--mode", choices=["local", "kinesis"], default="local")
    parser.add_argument("--stream-name", default=None)
    parser.add_argument("--region", default=None)
    args = parser.parse_args()

    try:
        if args.mode == "local":
            consume_local_spool()
        else:
            consume_kinesis(stream_name=args.stream_name, region=args.region)
        return 0
    except (ClientError, RuntimeError, ValueError) as exc:
        logger.error("Streaming consumer failed: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
