"""Stage 5A: Simulated live order event producer (local spool or AWS Kinesis)."""

from __future__ import annotations

import argparse
import json
import logging
import random
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from ingestion.config import BRONZE_STREAM_DIR, SAMPLE_DIR, AwsSettings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("streaming_producer")

PAYMENT_TYPES = ["credit_card", "boleto", "voucher", "debit_card"]
ORDER_STATUSES = ["created", "approved", "processing", "shipped", "delivered"]
STATES = ["SP", "RJ", "MG", "RS", "PR", "SC", "BA", "DF", "GO", "PE"]


def _load_sample_ids(filename: str, column: str, fallback: list[str]) -> list[str]:
    """Load real sample product/seller IDs so streaming orders join cleanly with dims."""
    import csv

    sample_path = SAMPLE_DIR / filename
    if not sample_path.exists():
        return fallback
    with sample_path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        values = [row[column] for row in reader if row.get(column)]
    return values or fallback


def generate_order_event(
    product_ids: list[str],
    seller_ids: list[str],
    customer_ids: list[str],
    rng: random.Random,
) -> dict:
    """Create one realistic synthetic order event distinct from historical Olist rows."""
    now = datetime.now(timezone.utc)
    price = round(rng.uniform(25.0, 950.0), 2)
    freight = round(rng.uniform(10.0, 65.0), 2)
    qty = rng.randint(1, 3)
    status = rng.choices(ORDER_STATUSES, weights=[20, 25, 25, 20, 10], k=1)[0]

    return {
        "event_id": str(uuid.uuid4()),
        "order_id": f"stream_{uuid.uuid4().hex[:16]}",
        "customer_id": rng.choice(customer_ids),
        "customer_state": rng.choice(STATES),
        "product_id": rng.choice(product_ids),
        "seller_id": rng.choice(seller_ids),
        "quantity": qty,
        "price_brl": price,
        "freight_value_brl": freight,
        "payment_total_brl": round(price * qty + freight, 2),
        "payment_type": rng.choice(PAYMENT_TYPES),
        "payment_installments": rng.randint(1, 6),
        "order_status": status,
        "source_system": "kinesis_stream",
        "event_timestamp": now.isoformat(),
    }


def create_kinesis_client(region: str):
    """Create a configured boto3 Kinesis client."""
    cfg = Config(
        retries={"total_max_attempts": 3, "mode": "adaptive"},
        connect_timeout=5,
        read_timeout=15,
    )
    return boto3.client("kinesis", region_name=region, config=cfg)


def publish_events(
    mode: str,
    num_events: int,
    interval_sec: float = 0.0,
    stream_name: str | None = None,
    region: str | None = None,
    spool_dir: Path = BRONZE_STREAM_DIR / "incoming",
    seed: int = 42,
) -> list[dict]:
    """Generate and publish simulated order events to local spool or AWS Kinesis."""
    if mode not in {"local", "kinesis"}:
        raise ValueError(f"Unsupported mode: {mode}. Expected 'local' or 'kinesis'.")

    rng = random.Random(seed)
    product_ids = _load_sample_ids("olist_products_dataset.csv", "product_id", ["prod_sample_001"])
    seller_ids = _load_sample_ids("olist_sellers_dataset.csv", "seller_id", ["seller_sample_001"])
    customer_ids = _load_sample_ids("olist_customers_dataset.csv", "customer_id", ["cust_sample_001"])

    events: list[dict] = []
    for idx in range(num_events):
        events.append(generate_order_event(product_ids, seller_ids, customer_ids, rng))
        if interval_sec > 0 and idx < num_events - 1:
            time.sleep(interval_sec)

    if mode == "local":
        spool_dir.mkdir(parents=True, exist_ok=True)
        batch_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        out_file = spool_dir / f"orders_{batch_ts}_{uuid.uuid4().hex[:6]}.jsonl"
        with out_file.open("w", encoding="utf-8") as handle:
            for event in events:
                handle.write(json.dumps(event) + "\n")
        logger.info("Wrote %d streaming events to %s", len(events), out_file)
    else:
        settings = AwsSettings()
        target_stream = stream_name or settings.kinesis_stream_name
        target_region = region or settings.region
        kinesis = create_kinesis_client(target_region)

        # Kinesis PutRecords accepts up to 500 records per API call
        for start in range(0, len(events), 500):
            batch = events[start : start + 500]
            records = [
                {
                    "Data": (json.dumps(evt) + "\n").encode("utf-8"),
                    "PartitionKey": evt["order_id"],
                }
                for evt in batch
            ]
            resp = kinesis.put_records(StreamName=target_stream, Records=records)
            failed = resp.get("FailedRecordCount", 0)
            if failed:
                raise RuntimeError(f"Kinesis PutRecords had {failed} failed records.")
        logger.info("Published %d events to Kinesis stream %s", len(events), target_stream)

    return events


def main() -> int:
    parser = argparse.ArgumentParser(description="Simulate live e-commerce order events.")
    parser.add_argument("--mode", choices=["local", "kinesis"], default="local")
    parser.add_argument("--count", type=int, default=50, help="Number of events to emit.")
    parser.add_argument("--interval", type=float, default=0.0, help="Delay between events (sec).")
    parser.add_argument("--stream-name", default=None)
    parser.add_argument("--region", default=None)
    args = parser.parse_args()

    try:
        publish_events(
            mode=args.mode,
            num_events=args.count,
            interval_sec=args.interval,
            stream_name=args.stream_name,
            region=args.region,
        )
        return 0
    except (ClientError, RuntimeError, ValueError) as exc:
        logger.error("Streaming producer failed: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
