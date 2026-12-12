"""End-to-end local pipeline orchestrator executing all stages with timing and audit logs."""

from __future__ import annotations

import argparse
import logging
import sqlite3
import sys
import time
import uuid
from datetime import datetime, timezone

from ingestion.batch_ingestion import ingest_batch
from ingestion.config import WAREHOUSE_DIR
from ingestion.monitoring import record_pipeline_run
from ingestion.streaming_producer import publish_events
from scripts.run_bi_queries import run_queries
from spark.bronze.bronze_ingest import run_bronze_parquet
from spark.gold.build_gold import run_gold_pipeline
from spark.silver.transform_silver import run_silver_pipeline
from spark.streaming.stream_orders import run_structured_streaming
from sql.load_warehouse import load_to_sqlite
from streaming.kinesis_consumer import consume_local_spool

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("run_pipeline")


def _insert_sqlite_audit(entry: dict) -> None:
    db_path = WAREHOUSE_DIR / "ecommerce.sqlite"
    if not db_path.exists():
        return
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(
            """
            INSERT INTO pipeline_run_logs (
                run_id, pipeline_name, stage, status,
                records_processed, records_quarantined, quarantine_pct,
                duration_sec, error_message, executed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            (
                entry["run_id"],
                entry["pipeline_name"],
                entry["stage"],
                entry["status"],
                entry["records_processed"],
                entry["records_quarantined"],
                entry["quarantine_pct"],
                entry["duration_sec"],
                entry["error_message"],
                entry["executed_at_utc"],
            ),
        )
        conn.commit()
    finally:
        conn.close()


def run_end_to_end(
    ingestion_date: str,
    stream_events: int = 25,
    skip_bronze_parquet: bool = False,
) -> dict:
    """Execute batch + streaming + PySpark Medallion + Warehouse + BI end-to-end."""
    run_id = f"e2e_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:6]}"
    audits: list[dict] = []

    def timed_stage(stage_name: str, fn) -> tuple:
        start = time.perf_counter()
        result = fn()
        elapsed = time.perf_counter() - start
        return result, elapsed

    # 1. Batch ingestion -> Bronze CSV
    manifest, dur = timed_stage(
        "batch_ingestion",
        lambda: ingest_batch(mode="local", ingestion_date=ingestion_date),
    )
    audits.append(
        record_pipeline_run(
            run_id=run_id,
            pipeline_name="e2e_local_pipeline",
            stage="batch_ingestion",
            status="SUCCESS",
            records_processed=manifest["total_rows"],
            duration_sec=dur,
        )
    )

    # 2. Optional Bronze Parquet standardization
    if not skip_bronze_parquet:
        bronze_counts, dur = timed_stage(
            "bronze_parquet",
            lambda: run_bronze_parquet(ingestion_date=ingestion_date),
        )
        audits.append(
            record_pipeline_run(
                run_id=run_id,
                pipeline_name="e2e_local_pipeline",
                stage="bronze_parquet",
                status="SUCCESS",
                records_processed=sum(bronze_counts.values()),
                duration_sec=dur,
            )
        )

    # 3. Silver + Quarantine
    dq_report, dur = timed_stage(
        "silver_transform",
        lambda: run_silver_pipeline(ingestion_date=ingestion_date),
    )
    audits.append(
        record_pipeline_run(
            run_id=run_id,
            pipeline_name="e2e_local_pipeline",
            stage="silver_transform",
            status="SUCCESS",
            records_processed=dq_report["total_valid_rows"],
            records_quarantined=dq_report["total_quarantined_rows"],
            duration_sec=dur,
        )
    )

    # 4. Streaming producer -> Kinesis local spool consumer + Spark micro-batch
    if stream_events > 0:
        publish_events(mode="local", num_events=stream_events)
        stream_counts, dur = timed_stage(
            "streaming_consumer",
            lambda: consume_local_spool(event_date=ingestion_date),
        )
        audits.append(
            record_pipeline_run(
                run_id=run_id,
                pipeline_name="e2e_local_pipeline",
                stage="streaming_consumer",
                status="SUCCESS",
                records_processed=stream_counts["valid"],
                records_quarantined=stream_counts["quarantined"],
                duration_sec=dur,
            )
        )
        # Also emit a second micro-batch to exercise Spark Structured Streaming path
        publish_events(mode="local", num_events=max(5, stream_events // 5), seed=99)
        spark_stream_rows, dur = timed_stage(
            "spark_structured_streaming",
            lambda: run_structured_streaming(),
        )
        audits.append(
            record_pipeline_run(
                run_id=run_id,
                pipeline_name="e2e_local_pipeline",
                stage="spark_structured_streaming",
                status="SUCCESS",
                records_processed=spark_stream_rows,
                duration_sec=dur,
            )
        )

    # 5. Gold Star Schema (batch + streaming unified)
    gold_counts, dur = timed_stage("gold_build", lambda: run_gold_pipeline(include_streaming=True))
    audits.append(
        record_pipeline_run(
            run_id=run_id,
            pipeline_name="e2e_local_pipeline",
            stage="gold_build",
            status="SUCCESS",
            records_processed=sum(gold_counts.values()),
            duration_sec=dur,
        )
    )

    # 6. Load SQLite Warehouse + Views + Audit table
    wh_counts, dur = timed_stage("load_warehouse", lambda: load_to_sqlite())
    audits.append(
        record_pipeline_run(
            run_id=run_id,
            pipeline_name="e2e_local_pipeline",
            stage="load_warehouse",
            status="SUCCESS",
            records_processed=sum(wh_counts.values()),
            duration_sec=dur,
        )
    )
    for entry in audits:
        _insert_sqlite_audit(entry)

    # 7. Run BI Queries
    bi_summary, _ = timed_stage("bi_queries", lambda: run_queries())
    logger.info("End-to-end run %s completed successfully.", run_id)
    return {"run_id": run_id, "gold_counts": gold_counts, "bi_summary": bi_summary}


def main() -> int:
    parser = argparse.ArgumentParser(description="Run full local batch + streaming pipeline.")
    parser.add_argument(
        "--ingestion-date",
        default=datetime.now(timezone.utc).strftime("%Y-%m-%d"),
    )
    parser.add_argument("--stream-events", type=int, default=25)
    parser.add_argument("--skip-bronze-parquet", action="store_true")
    args = parser.parse_args()

    try:
        run_end_to_end(
            ingestion_date=args.ingestion_date,
            stream_events=args.stream_events,
            skip_bronze_parquet=args.skip_bronze_parquet,
        )
        return 0
    except (FileNotFoundError, RuntimeError, ValueError) as exc:
        logger.error("Pipeline run failed: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
