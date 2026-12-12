"""Shared configuration and dataset table registry for the e-commerce pipeline."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

RAW_DIR = PROJECT_ROOT / "data" / "raw"
SAMPLE_DIR = PROJECT_ROOT / "data" / "sample"
BRONZE_BATCH_DIR = PROJECT_ROOT / "data" / "bronze" / "batch"
BRONZE_STREAM_DIR = PROJECT_ROOT / "data" / "bronze" / "streaming" / "live_orders"
SILVER_DIR = PROJECT_ROOT / "data" / "silver"
QUARANTINE_DIR = PROJECT_ROOT / "data" / "quarantine"
GOLD_DIR = PROJECT_ROOT / "data" / "gold"
WAREHOUSE_DIR = PROJECT_ROOT / "data" / "warehouse"

OLIST_ENTITIES: dict[str, str] = {
    "olist_orders": "olist_orders_dataset.csv",
    "olist_customers": "olist_customers_dataset.csv",
    "olist_order_items": "olist_order_items_dataset.csv",
    "olist_order_payments": "olist_order_payments_dataset.csv",
    "olist_order_reviews": "olist_order_reviews_dataset.csv",
    "olist_products": "olist_products_dataset.csv",
    "olist_sellers": "olist_sellers_dataset.csv",
    "olist_geolocation": "olist_geolocation_dataset.csv",
    "product_category_translation": "product_category_name_translation.csv",
}


@dataclass(frozen=True)
class AwsSettings:
    """AWS resource settings loaded from environment variables."""

    region: str = os.getenv("AWS_REGION", "us-east-1")
    s3_bucket: str = os.getenv("AWS_S3_BUCKET", "")
    s3_bronze_prefix: str = os.getenv("S3_BRONZE_PREFIX", "bronze/batch")
    s3_streaming_prefix: str = os.getenv("S3_STREAMING_PREFIX", "bronze/streaming")
    kinesis_stream_name: str = os.getenv("KINESIS_STREAM_NAME", "ecommerce-orders-stream")
