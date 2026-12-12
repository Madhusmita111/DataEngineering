"""Tests for Stage 5 streaming producer and consumer (local and moto-mocked Kinesis)."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd

from ingestion.streaming_producer import publish_events
from streaming.kinesis_consumer import (
    consume_kinesis,
    consume_local_spool,
    validate_event,
)


def test_validate_event_accepts_valid_and_rejects_bad_events() -> None:
    good = {
        "order_id": "stream_abc123",
        "customer_id": "cust_1",
        "payment_total_brl": 120.5,
        "order_status": "approved",
        "event_timestamp": "2026-12-11T10:00:00+00:00",
    }
    assert validate_event(good) == (True, None)

    bad_amount = {**good, "payment_total_brl": -5.0}
    ok, reason = validate_event(bad_amount)
    assert not ok
    assert reason == "non_positive_payment"

    bad_prefix = {**good, "order_id": "olist_123"}
    ok2, reason2 = validate_event(bad_prefix)
    assert not ok2
    assert reason2 == "invalid_stream_order_prefix"


def test_local_streaming_round_trip_quarantines_bad_lines(tmp_path: Path) -> None:
    bronze_stream = tmp_path / "bronze_stream"
    silver_dir = tmp_path / "silver"
    quarantine_dir = tmp_path / "quarantine"
    incoming = bronze_stream / "incoming"

    events = publish_events(mode="local", num_events=5, spool_dir=incoming, seed=7)
    assert len(events) == 5

    # Inject one malformed JSON line and one invalid negative-amount event
    bad_file = incoming / "corrupt.jsonl"
    bad_file.write_text(
        "{not_valid_json\n"
        + json.dumps(
            {
                "order_id": "stream_bad01",
                "customer_id": "c1",
                "payment_total_brl": -10,
                "order_status": "created",
                "event_timestamp": "2026-12-11T10:00:00Z",
            }
        )
        + "\n",
        encoding="utf-8",
    )

    counts = consume_local_spool(
        event_date="2026-12-11",
        bronze_stream_dir=bronze_stream,
        silver_dir=silver_dir,
        quarantine_dir=quarantine_dir,
    )
    assert counts["valid"] == 5
    assert counts["quarantined"] == 2

    silver_files = list((silver_dir / "live_orders" / "event_date=2026-12-11").glob("*.parquet"))
    assert len(silver_files) == 1
    assert len(pd.read_parquet(silver_files[0])) == 5


def test_kinesis_producer_and_consumer_round_trip(tmp_path: Path) -> None:
    region = "us-east-1"
    stream_name = "test-orders-stream"

    stored_records: list[dict] = []
    mock_kinesis = MagicMock()

    def fake_put_records(StreamName: str, Records: list[dict]) -> dict:
        assert StreamName == stream_name
        stored_records.extend(Records)
        return {"FailedRecordCount": 0}

    mock_kinesis.put_records.side_effect = fake_put_records
    mock_kinesis.list_shards.return_value = {"Shards": [{"ShardId": "shardId-000000000000"}]}
    mock_kinesis.get_shard_iterator.return_value = {"ShardIterator": "iter-1"}

    def fake_get_records(ShardIterator: str, Limit: int = 500) -> dict:
        if ShardIterator == "iter-1":
            return {
                "Records": [{"Data": rec["Data"]} for rec in stored_records],
                "NextShardIterator": "iter-2",
            }
        return {"Records": [], "NextShardIterator": None}

    mock_kinesis.get_records.side_effect = fake_get_records

    with (
        patch("ingestion.streaming_producer.create_kinesis_client", return_value=mock_kinesis),
        patch("streaming.kinesis_consumer.boto3.client", return_value=mock_kinesis),
    ):
        events = publish_events(
            mode="kinesis",
            num_events=4,
            stream_name=stream_name,
            region=region,
            seed=99,
        )
        assert len(events) == 4

        counts = consume_kinesis(
            stream_name=stream_name,
            region=region,
            bronze_stream_dir=tmp_path / "bronze_stream",
            silver_dir=tmp_path / "silver",
            quarantine_dir=tmp_path / "quarantine",
        )
        assert counts["valid"] == 4
        assert counts["quarantined"] == 0
