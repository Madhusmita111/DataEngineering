"""Stage 3B: Build Gold dimensional star schema Parquet tables from Silver."""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ingestion.config import GOLD_DIR, SILVER_DIR
from spark.common import build_spark_session, read_parquet, write_parquet

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("gold_build")


def build_dim_customer(customers: DataFrame, geolocation: DataFrame) -> DataFrame:
    geo = geolocation.select(
        F.col("geolocation_zip_code_prefix").alias("customer_zip_code_prefix"),
        F.col("geolocation_lat").alias("customer_lat"),
        F.col("geolocation_lng").alias("customer_lng"),
    )
    return customers.join(geo, on="customer_zip_code_prefix", how="left").select(
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
        "customer_lat",
        "customer_lng",
    )


def build_dim_seller(sellers: DataFrame, geolocation: DataFrame) -> DataFrame:
    geo = geolocation.select(
        F.col("geolocation_zip_code_prefix").alias("seller_zip_code_prefix"),
        F.col("geolocation_lat").alias("seller_lat"),
        F.col("geolocation_lng").alias("seller_lng"),
    )
    return sellers.join(geo, on="seller_zip_code_prefix", how="left").select(
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state",
        "seller_lat",
        "seller_lng",
    )


def build_dim_product(products: DataFrame) -> DataFrame:
    return products.select(
        "product_id",
        "product_category_pt",
        "product_category_en",
        "product_name_length",
        "product_description_length",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm",
    )


def build_dim_date(orders: DataFrame, live_orders: DataFrame | None = None) -> DataFrame:
    batch_dates = orders.select(F.to_date("order_purchase_timestamp").alias("full_date"))
    if live_orders is not None:
        stream_dates = live_orders.select(
            F.to_date(F.to_timestamp("event_timestamp")).alias("full_date")
        )
        distinct_dates = batch_dates.unionByName(stream_dates).dropna().distinct()
    else:
        distinct_dates = batch_dates.dropna().distinct()
    return distinct_dates.select(
        F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"),
        "full_date",
        F.year("full_date").alias("year"),
        F.quarter("full_date").alias("quarter"),
        F.month("full_date").alias("month"),
        F.date_format("full_date", "MMMM").alias("month_name"),
        F.dayofmonth("full_date").alias("day_of_month"),
        F.dayofweek("full_date").alias("day_of_week"),
        F.dayofweek("full_date").isin([1, 7]).alias("is_weekend"),
    )


def build_fact_orders(
    orders: DataFrame,
    customers: DataFrame,
    order_items: DataFrame,
    order_payments: DataFrame,
    order_reviews: DataFrame,
) -> DataFrame:
    items_agg = order_items.groupBy("order_id").agg(
        F.count("*").alias("item_count"),
        F.round(F.sum("price"), 2).alias("items_subtotal_brl"),
        F.round(F.sum("freight_value"), 2).alias("freight_total_brl"),
    )

    # Identify primary payment type (highest payment_value per order)
    pay_rank_win = Window.partitionBy("order_id").orderBy(
        F.col("payment_value").desc(), F.col("payment_sequential").asc()
    )
    primary_pay = (
        order_payments.withColumn("_rn", F.row_number().over(pay_rank_win))
        .filter(F.col("_rn") == 1)
        .select("order_id", F.col("payment_type").alias("primary_payment_type"))
    )
    payments_agg = (
        order_payments.groupBy("order_id")
        .agg(
            F.round(F.sum("payment_value"), 2).alias("payment_total_brl"),
            F.max("payment_installments").alias("max_installments"),
        )
        .join(primary_pay, on="order_id", how="left")
    )

    reviews_agg = order_reviews.groupBy("order_id").agg(
        F.round(F.avg("review_score"), 2).alias("avg_review_score")
    )

    customer_lookup = customers.select("customer_id", "customer_unique_id", "customer_state")

    return (
        orders.join(customer_lookup, on="customer_id", how="left")
        .join(items_agg, on="order_id", how="left")
        .join(payments_agg, on="order_id", how="left")
        .join(reviews_agg, on="order_id", how="left")
        .select(
            "order_id",
            "customer_id",
            "customer_unique_id",
            "customer_state",
            F.date_format(F.to_date("order_purchase_timestamp"), "yyyyMMdd")
            .cast("int")
            .alias("order_date_key"),
            "order_status",
            F.lit("olist_batch").alias("source_system"),
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
            F.coalesce(F.col("item_count"), F.lit(0)).alias("item_count"),
            F.coalesce(F.col("items_subtotal_brl"), F.lit(0.0)).alias("items_subtotal_brl"),
            F.coalesce(F.col("freight_total_brl"), F.lit(0.0)).alias("freight_total_brl"),
            F.coalesce(F.col("payment_total_brl"), F.lit(0.0)).alias("payment_total_brl"),
            F.coalesce(F.col("primary_payment_type"), F.lit("unknown")).alias("primary_payment_type"),
            F.coalesce(F.col("max_installments"), F.lit(0)).alias("max_installments"),
            "avg_review_score",
            F.when(
                (F.col("order_status") == "delivered")
                & F.col("order_delivered_customer_date").isNotNull(),
                F.round(
                    (
                        F.unix_timestamp("order_delivered_customer_date")
                        - F.unix_timestamp("order_purchase_timestamp")
                    )
                    / 86400.0,
                    2,
                ),
            ).alias("delivery_days"),
            F.when(
                (F.col("order_status") == "delivered")
                & F.col("order_delivered_customer_date").isNotNull()
                & F.col("order_estimated_delivery_date").isNotNull(),
                F.col("order_delivered_customer_date") > F.col("order_estimated_delivery_date"),
            )
            .otherwise(F.lit(False))
            .alias("is_late_delivery"),
            F.year("order_purchase_timestamp").alias("order_year"),
            F.month("order_purchase_timestamp").alias("order_month"),
        )
    )


def build_fact_order_items(order_items: DataFrame, orders: DataFrame) -> DataFrame:
    order_dates = orders.select(
        "order_id",
        F.date_format(F.to_date("order_purchase_timestamp"), "yyyyMMdd")
        .cast("int")
        .alias("order_date_key"),
        "order_status",
    )
    return order_items.join(order_dates, on="order_id", how="inner").select(
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "order_date_key",
        "order_status",
        F.lit("olist_batch").alias("source_system"),
        "shipping_limit_date",
        F.round(F.col("price"), 2).alias("price_brl"),
        F.round(F.col("freight_value"), 2).alias("freight_value_brl"),
        F.round(F.col("price") + F.col("freight_value"), 2).alias("item_total_brl"),
    )


def build_stream_fact_orders(live_orders: DataFrame, customers: DataFrame) -> DataFrame:
    """Project Silver streaming order events onto the Gold fact_orders schema."""
    customer_lookup = customers.select("customer_id", "customer_unique_id")
    return (
        live_orders.dropDuplicates(["order_id"])
        .join(customer_lookup, on="customer_id", how="left")
        .withColumn("order_ts", F.to_timestamp("event_timestamp"))
        .select(
            "order_id",
            "customer_id",
            F.coalesce(F.col("customer_unique_id"), F.col("customer_id")).alias("customer_unique_id"),
            "customer_state",
            F.date_format(F.to_date("order_ts"), "yyyyMMdd").cast("int").alias("order_date_key"),
            F.lower(F.trim(F.col("order_status"))).alias("order_status"),
            F.coalesce(F.col("source_system"), F.lit("kinesis_stream")).alias("source_system"),
            F.col("order_ts").alias("order_purchase_timestamp"),
            F.col("order_ts").alias("order_approved_at"),
            F.lit(None).cast(T.TimestampType()).alias("order_delivered_carrier_date"),
            F.when(F.lower(F.col("order_status")) == "delivered", F.col("order_ts"))
            .otherwise(F.lit(None).cast(T.TimestampType()))
            .alias("order_delivered_customer_date"),
            F.date_add(F.to_date("order_ts"), 5).cast(T.TimestampType()).alias("order_estimated_delivery_date"),
            F.coalesce(F.col("quantity"), F.lit(1)).cast("long").alias("item_count"),
            F.round(F.col("price_brl") * F.coalesce(F.col("quantity"), F.lit(1)), 2).alias("items_subtotal_brl"),
            F.round(F.col("freight_value_brl"), 2).alias("freight_total_brl"),
            F.round(F.col("payment_total_brl"), 2).alias("payment_total_brl"),
            F.coalesce(F.col("payment_type"), F.lit("credit_card")).alias("primary_payment_type"),
            F.coalesce(F.col("payment_installments"), F.lit(1)).cast("int").alias("max_installments"),
            F.lit(None).cast(T.DoubleType()).alias("avg_review_score"),
            F.when(F.lower(F.col("order_status")) == "delivered", F.lit(0.0))
            .otherwise(F.lit(None).cast(T.DoubleType()))
            .alias("delivery_days"),
            F.lit(False).alias("is_late_delivery"),
            F.year("order_ts").alias("order_year"),
            F.month("order_ts").alias("order_month"),
        )
    )


def build_stream_fact_order_items(live_orders: DataFrame) -> DataFrame:
    """Project Silver streaming order events onto the Gold fact_order_items schema."""
    return (
        live_orders.dropDuplicates(["order_id"])
        .withColumn("order_ts", F.to_timestamp("event_timestamp"))
        .select(
            "order_id",
            F.lit(1).cast("int").alias("order_item_id"),
            "product_id",
            "seller_id",
            F.date_format(F.to_date("order_ts"), "yyyyMMdd").cast("int").alias("order_date_key"),
            F.lower(F.trim(F.col("order_status"))).alias("order_status"),
            F.coalesce(F.col("source_system"), F.lit("kinesis_stream")).alias("source_system"),
            F.date_add(F.to_date("order_ts"), 2).cast(T.TimestampType()).alias("shipping_limit_date"),
            F.round(F.col("price_brl") * F.coalesce(F.col("quantity"), F.lit(1)), 2).alias("price_brl"),
            F.round(F.col("freight_value_brl"), 2).alias("freight_value_brl"),
            F.round(F.col("payment_total_brl"), 2).alias("item_total_brl"),
        )
    )


def _load_optional_stream_silver(spark: SparkSession, silver_dir: Path) -> DataFrame | None:
    """Load Silver streaming events if any exist in live_orders or live_orders_spark."""
    frames: list[DataFrame] = []
    for folder in ("live_orders", "live_orders_spark"):
        candidate = silver_dir / folder
        if candidate.exists() and any(candidate.rglob("*.parquet")):
            frames.append(read_parquet(spark, candidate))
    if not frames:
        return None
    combined = frames[0]
    for extra in frames[1:]:
        combined = combined.unionByName(extra, allowMissingColumns=True)
    return combined.dropDuplicates(["order_id"])


def run_gold_pipeline(
    silver_dir: Path = SILVER_DIR,
    gold_dir: Path = GOLD_DIR,
    include_streaming: bool = True,
) -> dict[str, int]:
    """Read Silver Parquet tables and materialize Gold star-schema Parquet tables."""
    spark: SparkSession = build_spark_session("ecommerce_gold_build")
    try:
        orders = read_parquet(spark, silver_dir / "orders")
        customers = read_parquet(spark, silver_dir / "customers")
        order_items = read_parquet(spark, silver_dir / "order_items")
        order_payments = read_parquet(spark, silver_dir / "order_payments")
        order_reviews = read_parquet(spark, silver_dir / "order_reviews")
        products = read_parquet(spark, silver_dir / "products")
        sellers = read_parquet(spark, silver_dir / "sellers")
        geolocation = read_parquet(spark, silver_dir / "geolocation")

        live_orders = _load_optional_stream_silver(spark, silver_dir) if include_streaming else None

        fact_orders_df = build_fact_orders(
            orders, customers, order_items, order_payments, order_reviews
        )
        fact_items_df = build_fact_order_items(order_items, orders)

        if live_orders is not None:
            stream_orders_df = build_stream_fact_orders(live_orders, customers)
            stream_items_df = build_stream_fact_order_items(live_orders)
            fact_orders_df = fact_orders_df.unionByName(stream_orders_df).dropDuplicates(["order_id"])
            fact_items_df = fact_items_df.unionByName(stream_items_df).dropDuplicates(
                ["order_id", "order_item_id"]
            )
            logger.info("Merged %d streaming order(s) into Gold.", live_orders.count())

        outputs: list[tuple[str, DataFrame, list[str] | None]] = [
            ("dim_customer", build_dim_customer(customers, geolocation), None),
            ("dim_seller", build_dim_seller(sellers, geolocation), None),
            ("dim_product", build_dim_product(products), None),
            ("dim_date", build_dim_date(orders, live_orders), None),
            ("fact_orders", fact_orders_df, ["order_year", "order_month"]),
            ("fact_order_items", fact_items_df, None),
        ]

        counts: dict[str, int] = {}
        for table_name, df, partition_cols in outputs:
            row_count = write_parquet(df, gold_dir / table_name, partition_cols)
            counts[table_name] = row_count
            logger.info("Gold %-18s | rows=%d", table_name, row_count)
        return counts
    finally:
        spark.stop()


def main() -> int:
    parser = argparse.ArgumentParser(description="Build Gold star schema tables from Silver.")
    parser.parse_args()
    try:
        run_gold_pipeline()
        return 0
    except (FileNotFoundError, ValueError) as exc:
        logger.error("Gold build failed: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
