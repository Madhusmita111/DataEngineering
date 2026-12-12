"""Tests for Stage 3 PySpark Silver/Quarantine rules and Stage 7 monitoring."""

from __future__ import annotations

import json
from pathlib import Path

from ingestion.monitoring import record_pipeline_run
from spark.common import build_spark_session
from spark.silver.transform_silver import transform_orders, transform_products


def test_record_pipeline_run_appends_jsonl(tmp_path: Path) -> None:
    audit_file = tmp_path / "pipeline_runs.jsonl"
    entry = record_pipeline_run(
        run_id="run_001",
        pipeline_name="batch_ecommerce_pipeline",
        stage="silver",
        status="SUCCESS",
        records_processed=9992,
        records_quarantined=8,
        duration_sec=12.345,
        audit_file=audit_file,
    )
    assert entry["quarantine_pct"] == 0.08
    lines = audit_file.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 1
    assert json.loads(lines[0])["status"] == "SUCCESS"


def test_pyspark_orders_quarantines_delivered_without_timestamp(tmp_path: Path) -> None:
    csv_path = tmp_path / "orders.csv"
    csv_path.write_text(
        "order_id,customer_id,order_status,order_purchase_timestamp,order_approved_at,"
        "order_delivered_carrier_date,order_delivered_customer_date,order_estimated_delivery_date\n"
        "o1,c1,delivered,2026-01-01 10:00:00,2026-01-01 10:15:00,2026-01-02 10:00:00,2026-01-05 12:00:00,2026-01-08 00:00:00\n"
        "o2,c2,delivered,2026-01-01 11:00:00,2026-01-01 11:15:00,2026-01-02 11:00:00,,2026-01-08 00:00:00\n"
        "o3,c3,canceled,2026-01-01 12:00:00,,,,2026-01-08 00:00:00\n",
        encoding="utf-8",
    )

    spark = build_spark_session("test_orders_quarantine", master="local[1]")
    try:
        valid_df, quar_df = transform_orders(spark, csv_path)
        assert valid_df.count() == 2
        assert quar_df.count() == 1
        assert quar_df.collect()[0]["order_id"] == "o2"
        assert quar_df.collect()[0]["quarantine_reason"] == "delivered_missing_delivery_timestamp"
    finally:
        spark.stop()


def test_pyspark_products_preserves_null_weight_and_fixes_typos(tmp_path: Path) -> None:
    prod_csv = tmp_path / "products.csv"
    prod_csv.write_text(
        "product_id,product_category_name,product_name_lenght,product_description_lenght,"
        "product_photos_qty,product_weight_g,product_length_cm,product_height_cm,product_width_cm\n"
        "p1,beleza_saude,40,200,2,300,10,10,10\n"
        "p2,, , , , , , ,\n",
        encoding="utf-8",
    )
    trans_csv = tmp_path / "translation.csv"
    trans_csv.write_text(
        "product_category_name,product_category_name_english\n"
        "beleza_saude,health_beauty\n",
        encoding="utf-8",
    )

    spark = build_spark_session("test_products_null_safety", master="local[1]")
    try:
        valid_df, quar_df = transform_products(spark, prod_csv, trans_csv)
        assert valid_df.count() == 2
        assert quar_df.count() == 0
        rows = {r["product_id"]: r for r in valid_df.collect()}
        assert rows["p1"]["product_category_en"] == "health_beauty"
        assert rows["p2"]["product_category_en"] == "unknown"
        assert "product_name_length" in valid_df.columns
    finally:
        spark.stop()
