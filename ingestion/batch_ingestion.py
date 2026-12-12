"""Stage 2: Batch ingestion of Olist CSVs to local Bronze lake and/or Amazon S3."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.config import Config
from botocore.exceptions import ClientError

from ingestion.config import BRONZE_BATCH_DIR, OLIST_ENTITIES, RAW_DIR, AwsSettings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("batch_ingestion")


def compute_sha256(file_path: Path) -> str:
    """Compute SHA-256 hex digest for data integrity and manifest tracking."""
    digest = hashlib.sha256()
    with file_path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def count_csv_rows(file_path: Path) -> int:
    """Count logical CSV data rows (handles quoted multiline fields)."""
    with file_path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle)
        next(reader, None)  # skip header
        return sum(1 for _ in reader)


def create_s3_client(region: str):
    """Create a configured boto3 S3 client with adaptive retries."""
    client_config = Config(
        retries={"total_max_attempts": 3, "mode": "adaptive"},
        connect_timeout=5,
        read_timeout=30,
        max_pool_connections=16,
    )
    return boto3.client("s3", region_name=region, config=client_config)


def ensure_s3_bucket_exists(s3_client, bucket: str, region: str) -> None:
    """Verify the target S3 bucket exists or create it if owned/permitted."""
    try:
        s3_client.head_bucket(Bucket=bucket)
    except ClientError as exc:
        error_code = exc.response.get("Error", {}).get("Code", "")
        if error_code not in {"404", "NoSuchBucket"}:
            raise
        logger.info("Bucket %s not found; creating in %s...", bucket, region)
        if region == "us-east-1":
            s3_client.create_bucket(Bucket=bucket)
        else:
            s3_client.create_bucket(
                Bucket=bucket,
                CreateBucketConfiguration={"LocationConstraint": region},
            )
        waiter = s3_client.get_waiter("bucket_exists")
        waiter.wait(Bucket=bucket, WaiterConfig={"Delay": 2, "MaxAttempts": 15})


def ingest_batch(
    mode: str,
    ingestion_date: str,
    source_dir: Path = RAW_DIR,
    bronze_dir: Path = BRONZE_BATCH_DIR,
    bucket: str | None = None,
    region: str | None = None,
    s3_prefix: str = "bronze/batch",
) -> dict:
    """Ingest all 9 Olist CSV files into Bronze storage (local, S3, or both)."""
    if mode not in {"local", "s3", "both"}:
        raise ValueError(f"Unsupported mode: {mode}. Expected 'local', 's3', or 'both'.")

    settings = AwsSettings()
    target_bucket = bucket or settings.s3_bucket
    target_region = region or settings.region

    use_local = mode in {"local", "both"}
    use_s3 = mode in {"s3", "both"}

    s3_client = None
    transfer_config = None
    if use_s3:
        if not target_bucket:
            raise ValueError("S3 bucket must be specified via --bucket or AWS_S3_BUCKET.")
        s3_client = create_s3_client(target_region)
        ensure_s3_bucket_exists(s3_client, target_bucket, target_region)
        transfer_config = TransferConfig(
            multipart_threshold=8 * 1024 * 1024,
            max_concurrency=8,
            multipart_chunksize=8 * 1024 * 1024,
            use_threads=True,
        )

    ingested_at = datetime.now(timezone.utc).isoformat()
    records: list[dict] = []

    for entity_name, filename in OLIST_ENTITIES.items():
        src_path = source_dir / filename
        if not src_path.exists():
            raise FileNotFoundError(f"Required source file not found: {src_path}")

        row_count = count_csv_rows(src_path)
        size_bytes = src_path.stat().st_size
        sha256 = compute_sha256(src_path)

        local_dest: str | None = None
        s3_uri: str | None = None

        if use_local:
            dest_dir = bronze_dir / entity_name / f"ingestion_date={ingestion_date}"
            dest_dir.mkdir(parents=True, exist_ok=True)
            dest_file = dest_dir / filename
            shutil.copy2(src_path, dest_file)
            local_dest = str(dest_file)
            logger.info("Local Bronze: %s (%d rows, %d bytes)", dest_file, row_count, size_bytes)

        if use_s3 and s3_client is not None:
            s3_key = f"{s3_prefix.strip('/')}/{entity_name}/ingestion_date={ingestion_date}/{filename}"
            s3_client.upload_file(
                str(src_path),
                target_bucket,
                s3_key,
                Config=transfer_config,
                ExtraArgs={
                    "ContentType": "text/csv",
                    "Metadata": {
                        "entity": entity_name,
                        "ingestion_date": ingestion_date,
                        "sha256": sha256,
                        "row_count": str(row_count),
                    },
                },
            )
            s3_uri = f"s3://{target_bucket}/{s3_key}"
            logger.info("S3 Bronze: %s (%d rows)", s3_uri, row_count)

        records.append(
            {
                "entity": entity_name,
                "filename": filename,
                "row_count": row_count,
                "size_bytes": size_bytes,
                "sha256": sha256,
                "local_path": local_dest,
                "s3_uri": s3_uri,
            }
        )

    manifest = {
        "mode": mode,
        "ingestion_date": ingestion_date,
        "ingested_at_utc": ingested_at,
        "total_entities": len(records),
        "total_rows": sum(item["row_count"] for item in records),
        "entities": records,
    }

    if use_local:
        manifest_path = bronze_dir / f"_manifest_{ingestion_date}.json"
        manifest_path.parent.mkdir(parents=True, exist_ok=True)
        manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        logger.info("Wrote Bronze manifest: %s", manifest_path)

    if use_s3 and s3_client is not None:
        manifest_key = f"{s3_prefix.strip('/')}/_manifests/manifest_{ingestion_date}.json"
        s3_client.put_object(
            Bucket=target_bucket,
            Key=manifest_key,
            Body=json.dumps(manifest, indent=2).encode("utf-8"),
            ContentType="application/json",
        )
        logger.info("Uploaded Bronze manifest to s3://%s/%s", target_bucket, manifest_key)

    return manifest


def main() -> int:
    parser = argparse.ArgumentParser(description="Ingest raw Olist CSVs into Bronze storage.")
    parser.add_argument(
        "--mode",
        choices=["local", "s3", "both"],
        default="local",
        help="Target Bronze destination (default: local).",
    )
    parser.add_argument(
        "--ingestion-date",
        default=datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        help="Partition date YYYY-MM-DD (default: today UTC).",
    )
    parser.add_argument("--bucket", default=None, help="Target S3 bucket for s3/both modes.")
    parser.add_argument("--region", default=None, help="AWS region (default from AWS_REGION).")
    args = parser.parse_args()

    try:
        manifest = ingest_batch(
            mode=args.mode,
            ingestion_date=args.ingestion_date,
            bucket=args.bucket,
            region=args.region,
        )
        logger.info(
            "Batch ingestion finished: %d entities, %d total rows.",
            manifest["total_entities"],
            manifest["total_rows"],
        )
        return 0
    except (ClientError, FileNotFoundError, ValueError) as exc:
        logger.error("Batch ingestion failed: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
