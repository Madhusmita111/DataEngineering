"""Download the Olist Brazilian E-Commerce dataset into data/raw/ and create sample CSVs."""

from __future__ import annotations

import shutil
import zipfile
from pathlib import Path

import kagglehub
import pandas as pd
import requests
from requests import RequestException

PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = PROJECT_ROOT / "data" / "raw"
SAMPLE_DIR = PROJECT_ROOT / "data" / "sample"

KAGGLE_DATASET = "olistbr/brazilian-ecommerce"
KAGGLE_ZIP_URL = f"https://www.kaggle.com/api/v1/datasets/download/{KAGGLE_DATASET}"

EXPECTED_FILES = [
    "olist_customers_dataset.csv",
    "olist_geolocation_dataset.csv",
    "olist_order_items_dataset.csv",
    "olist_order_payments_dataset.csv",
    "olist_order_reviews_dataset.csv",
    "olist_orders_dataset.csv",
    "olist_products_dataset.csv",
    "olist_sellers_dataset.csv",
    "product_category_name_translation.csv",
]


def raw_files_present() -> bool:
    """Return True if all expected Olist CSV files already exist in data/raw/."""
    return all((RAW_DIR / name).exists() for name in EXPECTED_FILES)


def download_via_kagglehub() -> Path:
    """Download dataset using kagglehub and return its cache path."""
    print(f"Downloading {KAGGLE_DATASET} via kagglehub...")
    dataset_path = Path(kagglehub.dataset_download(KAGGLE_DATASET))
    return dataset_path


def download_via_http(dest_zip: Path) -> None:
    """Fallback: stream public Kaggle dataset ZIP directly via HTTP."""
    print(f"Downloading {KAGGLE_ZIP_URL} via HTTP...")
    with requests.get(KAGGLE_ZIP_URL, stream=True, timeout=120) as resp:
        resp.raise_for_status()
        with dest_zip.open("wb") as f:
            for chunk in resp.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    f.write(chunk)


def copy_csvs_from_dir(src_dir: Path) -> int:
    """Copy CSV files from src_dir into RAW_DIR. Return count copied."""
    copied = 0
    for csv_path in src_dir.glob("*.csv"):
        target = RAW_DIR / csv_path.name
        shutil.copy2(csv_path, target)
        copied += 1
    return copied


def generate_samples(sample_rows: int = 100) -> None:
    """Create lightweight sample CSVs in data/sample/ for version control and quick tests."""
    SAMPLE_DIR.mkdir(parents=True, exist_ok=True)
    for csv_path in sorted(RAW_DIR.glob("*.csv")):
        df = pd.read_csv(csv_path, nrows=sample_rows)
        sample_path = SAMPLE_DIR / csv_path.name
        df.to_csv(sample_path, index=False)
        print(f"Saved sample ({len(df)} rows): {sample_path.relative_to(PROJECT_ROOT)}")


def main() -> None:
    RAW_DIR.mkdir(parents=True, exist_ok=True)

    if raw_files_present():
        print("All 9 Olist CSV files already exist in data/raw/.")
    else:
        try:
            cache_dir = download_via_kagglehub()
            copied = copy_csvs_from_dir(cache_dir)
            print(f"Copied {copied} CSV files from kagglehub cache to {RAW_DIR}.")
        except (OSError, RequestException, ValueError) as exc:
            print(f"kagglehub download failed ({exc}); trying direct HTTP ZIP download...")
            zip_path = RAW_DIR / "olist_dataset.zip"
            download_via_http(zip_path)
            with zipfile.ZipFile(zip_path, "r") as zf:
                zf.extractall(RAW_DIR)
            zip_path.unlink(missing_ok=True)

    if not raw_files_present():
        missing = [f for f in EXPECTED_FILES if not (RAW_DIR / f).exists()]
        raise FileNotFoundError(f"Missing expected dataset files after download: {missing}")

    generate_samples()
    print("Olist dataset download and sampling complete.")


if __name__ == "__main__":
    main()
