"""Tests for Bronze Parquet, Gold batch+streaming unification, Spark streaming, and SQLite BI."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pandas as pd

from ingestion.batch_ingestion import ingest_batch
from ingestion.config import OLIST_ENTITIES
from ingestion.streaming_producer import publish_events
from scripts.run_bi_queries import run_queries
from spark.bronze.bronze_ingest import run_bronze_parquet
from spark.gold.build_gold import run_gold_pipeline
from spark.silver.transform_silver import run_silver_pipeline
from spark.streaming.stream_orders import run_structured_streaming
from sql.load_warehouse import load_to_sqlite
from streaming.kinesis_consumer import consume_local_spool


def _seed_mini_olist_raw(raw_dir: Path) -> None:
    raw_dir.mkdir(parents=True, exist_ok=True)
    (raw_dir / OLIST_ENTITIES["olist_customers"]).write_text(
        "customer_id,customer_unique_id,customer_zip_code_prefix,customer_city,customer_state\n"
        "c1,cu1,01310,sao paulo,SP\n"
        "c2,cu2,20040,rio de janeiro,RJ\n",
        encoding="utf-8",
    )
    (raw_dir / OLIST_ENTITIES["olist_geolocation"]).write_text(
        "geolocation_zip_code_prefix,geolocation_lat,geolocation_lng,geolocation_city,geolocation_state\n"
        "01310,-23.56,-46.65,sao paulo,SP\n"
        "01310,-23.56,-46.65,sao paulo,SP\n"
        "20040,-22.90,-43.17,rio de janeiro,RJ\n",
        encoding="utf-8",
    )
    (raw_dir / OLIST_ENTITIES["olist_orders"]).write_text(
        "order_id,customer_id,order_status,order_purchase_timestamp,order_approved_at,"
        "order_delivered_carrier_date,order_delivered_customer_date,order_estimated_delivery_date\n"
        "o1,c1,delivered,2026-01-01 10:00:00,2026-01-01 10:15:00,2026-01-02 10:00:00,2026-01-05 10:00:00,2026-01-08 00:00:00\n"
        "o2,c2,delivered,2026-01-02 10:00:00,2026-01-02 10:15:00,2026-01-03 10:00:00,,2026-01-08 00:00:00\n",
        encoding="utf-8",
    )
    (raw_dir / OLIST_ENTITIES["olist_order_items"]).write_text(
        "order_id,order_item_id,product_id,seller_id,shipping_limit_date,price,freight_value\n"
        "o1,1,p1,s1,2026-01-03 00:00:00,100.0,15.0\n",
        encoding="utf-8",
    )
    (raw_dir / OLIST_ENTITIES["olist_order_payments"]).write_text(
        "order_id,payment_sequential,payment_type,payment_installments,payment_value\n"
        "o1,1,credit_card,2,115.0\n",
        encoding="utf-8",
    )
    (raw_dir / OLIST_ENTITIES["olist_order_reviews"]).write_text(
        "review_id,order_id,review_score,review_comment_title,review_comment_message,review_creation_date,review_answer_timestamp\n"
        "r1,o1,5,Great,Fast delivery,2026-01-06 00:00:00,2026-01-06 12:00:00\n",
        encoding="utf-8",
    )
    (raw_dir / OLIST_ENTITIES["olist_products"]).write_text(
        "product_id,product_category_name,product_name_lenght,product_description_lenght,"
        "product_photos_qty,product_weight_g,product_length_cm,product_height_cm,product_width_cm\n"
        "p1,beleza_saude,25,100,1,300,10,10,10\n",
        encoding="utf-8",
    )
    (raw_dir / OLIST_ENTITIES["olist_sellers"]).write_text(
        "seller_id,seller_zip_code_prefix,seller_city,seller_state\n"
        "s1,01310,sao paulo,SP\n",
        encoding="utf-8",
    )
    (raw_dir / OLIST_ENTITIES["product_category_translation"]).write_text(
        "product_category_name,product_category_name_english\n"
        "beleza_saude,health_beauty\n",
        encoding="utf-8",
    )


def test_pyspark_e2e_bronze_silver_gold_stream_and_sqlite_bi(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    bronze_dir = tmp_path / "bronze"
    bronze_stream_dir = tmp_path / "bronze_stream"
    silver_dir = tmp_path / "silver"
    quarantine_dir = tmp_path / "quarantine"
    gold_dir = tmp_path / "gold"
    db_path = tmp_path / "warehouse" / "ecommerce.sqlite"
    ing_date = "2026-12-11"

    _seed_mini_olist_raw(raw_dir)
    ingest_batch(mode="local", ingestion_date=ing_date, source_dir=raw_dir, bronze_dir=bronze_dir)

    bronze_counts = run_bronze_parquet(ingestion_date=ing_date, bronze_dir=bronze_dir)
    assert bronze_counts["olist_orders"] == 2
    assert bronze_counts["olist_geolocation"] == 3

    dq = run_silver_pipeline(
        ingestion_date=ing_date,
        bronze_dir=bronze_dir,
        silver_dir=silver_dir,
        quarantine_dir=quarantine_dir,
        max_quarantine_pct=20.0,
    )
    assert dq["total_quarantined_rows"] == 1  # o2 delivered without delivery timestamp

    # Streaming micro-batch 1 (consumer) + micro-batch 2 (Spark Structured Streaming)
    publish_events(mode="local", num_events=3, spool_dir=bronze_stream_dir / "incoming", seed=1)
    stream_counts = consume_local_spool(
        event_date=ing_date,
        bronze_stream_dir=bronze_stream_dir,
        silver_dir=silver_dir,
        quarantine_dir=quarantine_dir,
    )
    assert stream_counts["valid"] == 3

    publish_events(mode="local", num_events=2, spool_dir=bronze_stream_dir / "incoming", seed=2)
    spark_rows = run_structured_streaming(
        input_dir=bronze_stream_dir / "incoming",
        output_dir=silver_dir / "live_orders_spark",
        checkpoint_dir=bronze_stream_dir / "_checkpoint",
    )
    assert spark_rows == 2
    # Re-running with no new files should be idempotent (0 rows)
    assert (
        run_structured_streaming(
            input_dir=bronze_stream_dir / "incoming",
            output_dir=silver_dir / "live_orders_spark",
            checkpoint_dir=bronze_stream_dir / "_checkpoint",
        )
        == 0
    )

    gold_counts = run_gold_pipeline(silver_dir=silver_dir, gold_dir=gold_dir, include_streaming=True)
    # 1 valid batch order + 5 streaming orders
    assert gold_counts["fact_orders"] == 6
    assert gold_counts["fact_order_items"] == 6

    wh_counts = load_to_sqlite(gold_dir=gold_dir, db_path=db_path)
    assert wh_counts["fact_orders"] == 6

    conn = sqlite3.connect(str(db_path))
    try:
        sources = dict(
            conn.execute("SELECT source_system, total_orders FROM vw_source_system_summary;").fetchall()
        )
        assert sources == {"olist_batch": 1, "kinesis_stream": 5}
    finally:
        conn.close()

    summary = run_queries(db_path=db_path, out_path=tmp_path / "bi_summary.json")
    assert summary["delivery_sla"]["delivered_orders"] >= 1
    assert len(summary["source_system_breakdown"]) == 2
    assert pd.DataFrame(summary["source_system_breakdown"])["orders"].sum() == 6
