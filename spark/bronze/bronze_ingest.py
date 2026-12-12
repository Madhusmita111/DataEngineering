"""Stage 3.0: Standardize raw Bronze CSVs into immutable Bronze Parquet with audit metadata."""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

from ingestion.config import BRONZE_BATCH_DIR, OLIST_ENTITIES
from spark.common import build_spark_session, read_bronze_csv, write_parquet

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("bronze_ingest")


def run_bronze_parquet(
    ingestion_date: str,
    bronze_dir: Path = BRONZE_BATCH_DIR,
) -> dict[str, int]:
    """Read raw Bronze CSVs and materialize immutable Bronze Parquet with lineage metadata."""
    spark = build_spark_session("ecommerce_bronze_parquet")
    counts: dict[str, int] = {}
    try:
        for entity_name, filename in OLIST_ENTITIES.items():
            csv_path = bronze_dir / entity_name / f"ingestion_date={ingestion_date}" / filename
            if not csv_path.exists():
                raise FileNotFoundError(f"Bronze CSV not found for {entity_name}: {csv_path}")

            df = (
                read_bronze_csv(spark, csv_path)
                .withColumn("_ingestion_date", F.lit(ingestion_date))
                .withColumn("_source_file", F.lit(filename))
                .withColumn("_ingested_at_utc", F.current_timestamp())
            )
            out_dir = bronze_dir / "_parquet" / entity_name / f"ingestion_date={ingestion_date}"
            row_count = write_parquet(df, out_dir)
            counts[entity_name] = row_count
            logger.info("Bronze Parquet %-28s | rows=%d", entity_name, row_count)
        return counts
    finally:
        spark.stop()


def main() -> int:
    parser = argparse.ArgumentParser(description="Convert raw Bronze CSVs to Bronze Parquet.")
    parser.add_argument(
        "--ingestion-date",
        default=datetime.now(timezone.utc).strftime("%Y-%m-%d"),
    )
    args = parser.parse_args()
    try:
        run_bronze_parquet(ingestion_date=args.ingestion_date)
        return 0
    except FileNotFoundError as exc:
        logger.error("Bronze Parquet job failed: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
