"""Stage 3A: Transform Bronze CSVs into Silver Parquet and Quarantine invalid records."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ingestion.config import (
    BRONZE_BATCH_DIR,
    OLIST_ENTITIES,
    QUARANTINE_DIR,
    SILVER_DIR,
)
from spark.common import build_spark_session, read_bronze_csv, write_parquet

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("silver_transform")

VALID_ORDER_STATUSES = [
    "delivered",
    "shipped",
    "canceled",
    "unavailable",
    "invoiced",
    "processing",
    "created",
    "approved",
]


def _resolve_bronze_file(bronze_dir: Path, entity: str, ingestion_date: str) -> Path:
    filename = OLIST_ENTITIES[entity]
    candidate = bronze_dir / entity / f"ingestion_date={ingestion_date}" / filename
    if not candidate.exists():
        raise FileNotFoundError(f"Bronze file not found for {entity}: {candidate}")
    return candidate


def _split_valid_quarantine(
    df: DataFrame,
    invalid_condition: F.Column,
    reason_expr: F.Column,
) -> tuple[DataFrame, DataFrame]:
    """Split a DataFrame into (valid_df, quarantine_df) with quarantine metadata."""
    flagged = df.withColumn("_is_invalid", F.coalesce(invalid_condition, F.lit(False)))
    valid_df = flagged.filter(~F.col("_is_invalid")).drop("_is_invalid")
    quarantine_df = (
        flagged.filter(F.col("_is_invalid"))
        .drop("_is_invalid")
        .withColumn("quarantine_reason", reason_expr)
        .withColumn("quarantined_at", F.current_timestamp())
    )
    return valid_df, quarantine_df


def transform_orders(spark: SparkSession, csv_path: Path) -> tuple[DataFrame, DataFrame]:
    raw = read_bronze_csv(spark, csv_path)
    cleaned = (
        raw.withColumn("order_status", F.lower(F.trim(F.col("order_status"))))
        .withColumn("order_purchase_timestamp", F.to_timestamp("order_purchase_timestamp"))
        .withColumn("order_approved_at", F.to_timestamp("order_approved_at"))
        .withColumn("order_delivered_carrier_date", F.to_timestamp("order_delivered_carrier_date"))
        .withColumn("order_delivered_customer_date", F.to_timestamp("order_delivered_customer_date"))
        .withColumn("order_estimated_delivery_date", F.to_timestamp("order_estimated_delivery_date"))
        .withColumn("purchase_year", F.year("order_purchase_timestamp"))
        .withColumn("purchase_month", F.month("order_purchase_timestamp"))
        .dropDuplicates(["order_id"])
    )

    reason_expr = (
        F.when(F.col("order_id").isNull() | F.col("customer_id").isNull(), "missing_primary_or_fk")
        .when(~F.col("order_status").isin(VALID_ORDER_STATUSES), "invalid_order_status")
        .when(
            (F.col("order_status") == "delivered")
            & F.col("order_delivered_customer_date").isNull(),
            "delivered_missing_delivery_timestamp",
        )
        .when(F.col("order_purchase_timestamp").isNull(), "missing_purchase_timestamp")
        .otherwise("unknown_rule")
    )
    invalid_cond = (
        F.col("order_id").isNull()
        | F.col("customer_id").isNull()
        | (~F.col("order_status").isin(VALID_ORDER_STATUSES))
        | ((F.col("order_status") == "delivered") & F.col("order_delivered_customer_date").isNull())
        | F.col("order_purchase_timestamp").isNull()
    )
    return _split_valid_quarantine(cleaned, invalid_cond, reason_expr)


def transform_customers(spark: SparkSession, csv_path: Path) -> tuple[DataFrame, DataFrame]:
    raw = read_bronze_csv(spark, csv_path)
    cleaned = (
        raw.withColumn("customer_zip_code_prefix", F.col("customer_zip_code_prefix").cast(T.IntegerType()))
        .withColumn("customer_city", F.lower(F.trim(F.col("customer_city"))))
        .withColumn("customer_state", F.upper(F.trim(F.col("customer_state"))))
        .dropDuplicates(["customer_id"])
    )
    invalid_cond = F.col("customer_id").isNull() | F.col("customer_unique_id").isNull()
    return _split_valid_quarantine(cleaned, invalid_cond, F.lit("missing_customer_keys"))


def transform_order_items(spark: SparkSession, csv_path: Path) -> tuple[DataFrame, DataFrame]:
    raw = read_bronze_csv(spark, csv_path)
    cleaned = (
        raw.withColumn("order_item_id", F.col("order_item_id").cast(T.IntegerType()))
        .withColumn("shipping_limit_date", F.to_timestamp("shipping_limit_date"))
        .withColumn("price", F.col("price").cast(T.DoubleType()))
        .withColumn("freight_value", F.col("freight_value").cast(T.DoubleType()))
        .dropDuplicates(["order_id", "order_item_id"])
    )
    reason_expr = (
        F.when(
            F.col("order_id").isNull() | F.col("product_id").isNull() | F.col("seller_id").isNull(),
            "missing_item_keys",
        )
        .when(F.col("price").isNull() | (F.col("price") <= 0), "non_positive_price")
        .when(F.col("freight_value").isNull() | (F.col("freight_value") < 0), "negative_freight")
        .otherwise("unknown_rule")
    )
    invalid_cond = (
        F.col("order_id").isNull()
        | F.col("product_id").isNull()
        | F.col("seller_id").isNull()
        | F.col("price").isNull()
        | (F.col("price") <= 0)
        | F.col("freight_value").isNull()
        | (F.col("freight_value") < 0)
    )
    return _split_valid_quarantine(cleaned, invalid_cond, reason_expr)


def transform_order_payments(spark: SparkSession, csv_path: Path) -> tuple[DataFrame, DataFrame]:
    raw = read_bronze_csv(spark, csv_path)
    cleaned = (
        raw.withColumn("payment_sequential", F.col("payment_sequential").cast(T.IntegerType()))
        .withColumn("payment_type", F.lower(F.trim(F.col("payment_type"))))
        .withColumn("payment_installments", F.col("payment_installments").cast(T.IntegerType()))
        .withColumn("payment_value", F.col("payment_value").cast(T.DoubleType()))
        .dropDuplicates(["order_id", "payment_sequential"])
    )
    invalid_cond = (
        F.col("order_id").isNull()
        | F.col("payment_value").isNull()
        | (F.col("payment_value") < 0)
        | F.col("payment_installments").isNull()
        | (F.col("payment_installments") < 0)
    )
    return _split_valid_quarantine(cleaned, invalid_cond, F.lit("invalid_payment_amount_or_key"))


def transform_order_reviews(spark: SparkSession, csv_path: Path) -> tuple[DataFrame, DataFrame]:
    raw = read_bronze_csv(spark, csv_path)
    typed = (
        raw.withColumn("review_score", F.col("review_score").cast(T.IntegerType()))
        .withColumn("review_creation_date", F.to_timestamp("review_creation_date"))
        .withColumn("review_answer_timestamp", F.to_timestamp("review_answer_timestamp"))
    )
    dedup_window = Window.partitionBy("review_id", "order_id").orderBy(
        F.col("review_answer_timestamp").desc_nulls_last()
    )
    cleaned = (
        typed.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    invalid_cond = (
        F.col("review_id").isNull()
        | F.col("order_id").isNull()
        | F.col("review_score").isNull()
        | (F.col("review_score") < 1)
        | (F.col("review_score") > 5)
    )
    return _split_valid_quarantine(cleaned, invalid_cond, F.lit("invalid_review_key_or_score"))


def transform_products(
    spark: SparkSession,
    products_csv: Path,
    translation_csv: Path,
) -> tuple[DataFrame, DataFrame]:
    raw_products = read_bronze_csv(spark, products_csv)
    raw_trans = read_bronze_csv(spark, translation_csv).dropDuplicates(["product_category_name"])

    cleaned = (
        raw_products.withColumnRenamed("product_name_lenght", "product_name_length")
        .withColumnRenamed("product_description_lenght", "product_description_length")
        .withColumn("product_name_length", F.col("product_name_length").cast(T.IntegerType()))
        .withColumn(
            "product_description_length",
            F.col("product_description_length").cast(T.IntegerType()),
        )
        .withColumn("product_photos_qty", F.col("product_photos_qty").cast(T.IntegerType()))
        .withColumn("product_weight_g", F.col("product_weight_g").cast(T.DoubleType()))
        .withColumn("product_length_cm", F.col("product_length_cm").cast(T.DoubleType()))
        .withColumn("product_height_cm", F.col("product_height_cm").cast(T.DoubleType()))
        .withColumn("product_width_cm", F.col("product_width_cm").cast(T.DoubleType()))
        .join(F.broadcast(raw_trans), on="product_category_name", how="left")
        .withColumn("product_category_pt", F.coalesce(F.col("product_category_name"), F.lit("unknown")))
        .withColumn(
            "product_category_en",
            F.coalesce(
                F.col("product_category_name_english"),
                F.col("product_category_name"),
                F.lit("unknown"),
            ),
        )
        .drop("product_category_name", "product_category_name_english")
        .dropDuplicates(["product_id"])
    )
    invalid_cond = F.col("product_id").isNull() | (F.col("product_weight_g") < 0)
    return _split_valid_quarantine(cleaned, invalid_cond, F.lit("invalid_product_key_or_weight"))


def transform_sellers(spark: SparkSession, csv_path: Path) -> tuple[DataFrame, DataFrame]:
    raw = read_bronze_csv(spark, csv_path)
    cleaned = (
        raw.withColumn("seller_zip_code_prefix", F.col("seller_zip_code_prefix").cast(T.IntegerType()))
        .withColumn("seller_city", F.lower(F.trim(F.col("seller_city"))))
        .withColumn("seller_state", F.upper(F.trim(F.col("seller_state"))))
        .dropDuplicates(["seller_id"])
    )
    invalid_cond = F.col("seller_id").isNull()
    return _split_valid_quarantine(cleaned, invalid_cond, F.lit("missing_seller_id"))


def transform_geolocation(spark: SparkSession, csv_path: Path) -> tuple[DataFrame, DataFrame]:
    """Deduplicate and aggregate geolocation to unique zip_code_prefix to avoid join fan-out."""
    raw = read_bronze_csv(spark, csv_path)
    typed = (
        raw.withColumn(
            "geolocation_zip_code_prefix",
            F.col("geolocation_zip_code_prefix").cast(T.IntegerType()),
        )
        .withColumn("geolocation_lat", F.col("geolocation_lat").cast(T.DoubleType()))
        .withColumn("geolocation_lng", F.col("geolocation_lng").cast(T.DoubleType()))
        .withColumn("geolocation_city", F.lower(F.trim(F.col("geolocation_city"))))
        .withColumn("geolocation_state", F.upper(F.trim(F.col("geolocation_state"))))
        .dropDuplicates()
    )
    valid_raw, quarantine_df = _split_valid_quarantine(
        typed,
        F.col("geolocation_zip_code_prefix").isNull(),
        F.lit("missing_zip_prefix"),
    )
    aggregated = valid_raw.groupBy("geolocation_zip_code_prefix").agg(
        F.avg("geolocation_lat").alias("geolocation_lat"),
        F.avg("geolocation_lng").alias("geolocation_lng"),
        F.first("geolocation_city", ignorenulls=True).alias("geolocation_city"),
        F.first("geolocation_state", ignorenulls=True).alias("geolocation_state"),
    )
    return aggregated, quarantine_df


def run_silver_pipeline(
    ingestion_date: str,
    bronze_dir: Path = BRONZE_BATCH_DIR,
    silver_dir: Path = SILVER_DIR,
    quarantine_dir: Path = QUARANTINE_DIR,
    max_quarantine_pct: float = 5.0,
) -> dict:
    """Execute all Silver transformations and emit Data Quality metrics."""
    spark = build_spark_session("ecommerce_silver_transform")
    try:
        jobs: list[tuple[str, tuple[DataFrame, DataFrame], list[str] | None]] = [
            (
                "orders",
                transform_orders(spark, _resolve_bronze_file(bronze_dir, "olist_orders", ingestion_date)),
                ["purchase_year", "purchase_month"],
            ),
            (
                "customers",
                transform_customers(
                    spark, _resolve_bronze_file(bronze_dir, "olist_customers", ingestion_date)
                ),
                None,
            ),
            (
                "order_items",
                transform_order_items(
                    spark, _resolve_bronze_file(bronze_dir, "olist_order_items", ingestion_date)
                ),
                None,
            ),
            (
                "order_payments",
                transform_order_payments(
                    spark, _resolve_bronze_file(bronze_dir, "olist_order_payments", ingestion_date)
                ),
                None,
            ),
            (
                "order_reviews",
                transform_order_reviews(
                    spark, _resolve_bronze_file(bronze_dir, "olist_order_reviews", ingestion_date)
                ),
                None,
            ),
            (
                "products",
                transform_products(
                    spark,
                    _resolve_bronze_file(bronze_dir, "olist_products", ingestion_date),
                    _resolve_bronze_file(bronze_dir, "product_category_translation", ingestion_date),
                ),
                None,
            ),
            (
                "sellers",
                transform_sellers(
                    spark, _resolve_bronze_file(bronze_dir, "olist_sellers", ingestion_date)
                ),
                None,
            ),
            (
                "geolocation",
                transform_geolocation(
                    spark, _resolve_bronze_file(bronze_dir, "olist_geolocation", ingestion_date)
                ),
                None,
            ),
        ]

        entity_metrics: list[dict] = []
        for entity_name, (valid_df, quar_df), partition_cols in jobs:
            valid_count = write_parquet(valid_df, silver_dir / entity_name, partition_cols)
            quar_count = quar_df.count()
            if quar_count > 0:
                write_parquet(
                    quar_df,
                    quarantine_dir / entity_name / f"run_date={ingestion_date}",
                )
            total = valid_count + quar_count
            quar_pct = round((quar_count / total) * 100, 4) if total > 0 else 0.0
            entity_metrics.append(
                {
                    "entity": entity_name,
                    "valid_rows": valid_count,
                    "quarantined_rows": quar_count,
                    "quarantine_pct": quar_pct,
                }
            )
            logger.info(
                "Silver %-15s | valid=%d | quarantined=%d (%.4f%%)",
                entity_name,
                valid_count,
                quar_count,
                quar_pct,
            )

        total_valid = sum(m["valid_rows"] for m in entity_metrics)
        total_quar = sum(m["quarantined_rows"] for m in entity_metrics)
        overall_pct = round((total_quar / (total_valid + total_quar)) * 100, 4)

        dq_report = {
            "run_date": ingestion_date,
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "total_valid_rows": total_valid,
            "total_quarantined_rows": total_quar,
            "overall_quarantine_pct": overall_pct,
            "max_quarantine_pct_threshold": max_quarantine_pct,
            "entities": entity_metrics,
        }
        quarantine_dir.mkdir(parents=True, exist_ok=True)
        report_path = quarantine_dir / f"_dq_report_{ingestion_date}.json"
        report_path.write_text(json.dumps(dq_report, indent=2), encoding="utf-8")
        logger.info("Saved DQ report: %s (overall quarantine %.4f%%)", report_path, overall_pct)

        if overall_pct > max_quarantine_pct:
            raise RuntimeError(
                f"Quarantine rate {overall_pct}% exceeded threshold {max_quarantine_pct}%."
            )
        return dq_report
    finally:
        spark.stop()


def main() -> int:
    parser = argparse.ArgumentParser(description="Run Silver PySpark transformations + Quarantine.")
    parser.add_argument(
        "--ingestion-date",
        default=datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        help="Bronze ingestion_date partition YYYY-MM-DD.",
    )
    parser.add_argument("--max-quarantine-pct", type=float, default=5.0)
    args = parser.parse_args()

    try:
        run_silver_pipeline(
            ingestion_date=args.ingestion_date,
            max_quarantine_pct=args.max_quarantine_pct,
        )
        return 0
    except (FileNotFoundError, RuntimeError, ValueError) as exc:
        logger.error("Silver transformation failed: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
