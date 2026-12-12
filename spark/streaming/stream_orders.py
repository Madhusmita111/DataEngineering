"""Stage 5C: PySpark Structured Streaming micro-batch processor for live orders."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ingestion.config import BRONZE_STREAM_DIR, SILVER_DIR
from spark.common import _has_winutils, build_spark_session, write_parquet

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("spark_structured_streaming")

STREAM_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType(), False),
        T.StructField("order_id", T.StringType(), False),
        T.StructField("customer_id", T.StringType(), False),
        T.StructField("customer_state", T.StringType(), True),
        T.StructField("product_id", T.StringType(), False),
        T.StructField("seller_id", T.StringType(), False),
        T.StructField("quantity", T.IntegerType(), True),
        T.StructField("price_brl", T.DoubleType(), True),
        T.StructField("freight_value_brl", T.DoubleType(), True),
        T.StructField("payment_total_brl", T.DoubleType(), True),
        T.StructField("payment_type", T.StringType(), True),
        T.StructField("payment_installments", T.IntegerType(), True),
        T.StructField("order_status", T.StringType(), True),
        T.StructField("source_system", T.StringType(), True),
        T.StructField("event_timestamp", T.StringType(), True),
    ]
)


def _transform_stream_df(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("event_ts", F.to_timestamp("event_timestamp"))
        .withColumn("event_date", F.to_date("event_ts").cast("string"))
        .filter(F.col("order_id").isNotNull() & (F.col("payment_total_brl") > 0))
    )


def run_structured_streaming(
    input_dir: Path = BRONZE_STREAM_DIR / "incoming",
    output_dir: Path = SILVER_DIR / "live_orders_spark",
    checkpoint_dir: Path = BRONZE_STREAM_DIR / "_spark_checkpoint",
) -> int:
    """Process streaming JSONL files using Spark Structured Streaming (with Windows fallback)."""
    input_dir.mkdir(parents=True, exist_ok=True)
    checkpoint_dir.mkdir(parents=True, exist_ok=True)

    spark = build_spark_session("ecommerce_structured_streaming")
    total_written = 0
    try:
        if _has_winutils():
            raw_stream = (
                spark.readStream.schema(STREAM_SCHEMA)
                .option("maxFilesPerTrigger", 100)
                .json(str(input_dir))
            )
            enriched = _transform_stream_df(raw_stream)

            def write_batch(batch_df: DataFrame, batch_id: int) -> None:
                nonlocal total_written
                if batch_df.isEmpty():
                    return
                written = write_parquet(batch_df, output_dir, partition_cols=["event_date"])
                total_written += written
                logger.info("Structured Streaming batch %d wrote %d rows", batch_id, written)

            query = (
                enriched.writeStream.foreachBatch(write_batch)
                .option("checkpointLocation", str(checkpoint_dir))
                .trigger(availableNow=True)
                .start()
            )
            query.awaitTermination()
            return total_written

        # Windows fallback without Hadoop winutils: file-level micro-batch tracking
        state_file = checkpoint_dir / "processed_files.json"
        processed: set[str] = (
            set(json.loads(state_file.read_text(encoding="utf-8"))) if state_file.exists() else set()
        )
        pending = [p for p in sorted(input_dir.glob("*.jsonl")) if p.name not in processed]
        if not pending:
            logger.info("No new JSONL micro-batch files in %s", input_dir)
            return 0

        raw_df = spark.read.schema(STREAM_SCHEMA).json([str(p) for p in pending])
        enriched = _transform_stream_df(raw_df)
        total_written = write_parquet(enriched, output_dir, partition_cols=["event_date"])
        processed.update(p.name for p in pending)
        state_file.write_text(json.dumps(sorted(processed), indent=2), encoding="utf-8")
        logger.info("Spark micro-batch wrote %d rows from %d file(s)", total_written, len(pending))
        return total_written
    finally:
        spark.stop()


def main() -> int:
    parser = argparse.ArgumentParser(description="Run Spark Structured Streaming on live orders.")
    parser.parse_args()
    run_structured_streaming()
    return 0


if __name__ == "__main__":
    sys.exit(main())
