"""Tests for Stage 2 batch ingestion (local Bronze and moto-mocked S3)."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock, patch

from ingestion.batch_ingestion import count_csv_rows, ingest_batch
from ingestion.config import OLIST_ENTITIES


def _create_mini_raw_dir(tmp_path: Path) -> Path:
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    for entity, filename in OLIST_ENTITIES.items():
        (raw_dir / filename).write_text(
            f"col_a,col_b\n{entity}_1,val1\n{entity}_2,\"line1\nline2\"\n",
            encoding="utf-8",
        )
    return raw_dir


def test_count_csv_rows_handles_multiline_quoted_fields(tmp_path: Path) -> None:
    sample = tmp_path / "reviews.csv"
    sample.write_text(
        'review_id,comment\nr1,"hello\nworld"\nr2,"single line"\n',
        encoding="utf-8",
    )
    assert count_csv_rows(sample) == 2


def test_ingest_batch_local_writes_partitions_and_manifest(tmp_path: Path) -> None:
    raw_dir = _create_mini_raw_dir(tmp_path)
    bronze_dir = tmp_path / "bronze"

    manifest = ingest_batch(
        mode="local",
        ingestion_date="2026-12-11",
        source_dir=raw_dir,
        bronze_dir=bronze_dir,
    )

    assert manifest["total_entities"] == 9
    assert manifest["total_rows"] == 18
    manifest_file = bronze_dir / "_manifest_2026-12-11.json"
    assert manifest_file.exists()
    loaded = json.loads(manifest_file.read_text(encoding="utf-8"))
    assert loaded["total_rows"] == 18


def test_ingest_batch_s3_uploads_all_entities_and_manifest(tmp_path: Path) -> None:
    raw_dir = _create_mini_raw_dir(tmp_path)
    bronze_dir = tmp_path / "bronze"
    bucket = "test-ecommerce-lake"

    mock_s3 = MagicMock()
    with patch("ingestion.batch_ingestion.create_s3_client", return_value=mock_s3):
        manifest = ingest_batch(
            mode="s3",
            ingestion_date="2026-12-11",
            source_dir=raw_dir,
            bronze_dir=bronze_dir,
            bucket=bucket,
            region="us-east-1",
        )

    assert manifest["total_entities"] == 9
    assert mock_s3.head_bucket.called
    assert mock_s3.upload_file.call_count == 9
    uploaded_keys = {call.args[2] for call in mock_s3.upload_file.call_args_list}
    assert "bronze/batch/olist_orders/ingestion_date=2026-12-11/olist_orders_dataset.csv" in uploaded_keys
    mock_s3.put_object.assert_called_once()
    assert mock_s3.put_object.call_args.kwargs["Key"] == "bronze/batch/_manifests/manifest_2026-12-11.json"
