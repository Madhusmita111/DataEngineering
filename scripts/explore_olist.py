"""Stage 1: Explore all Olist CSV files, keys, nulls, duplicates, and integrity checks."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = PROJECT_ROOT / "data" / "raw"
DOCS_DIR = PROJECT_ROOT / "docs"

# Expected candidate primary keys per dataset (single or composite)
CANDIDATE_KEYS: dict[str, list[str]] = {
    "olist_customers_dataset.csv": ["customer_id"],
    "olist_geolocation_dataset.csv": ["geolocation_zip_code_prefix"],
    "olist_order_items_dataset.csv": ["order_id", "order_item_id"],
    "olist_order_payments_dataset.csv": ["order_id", "payment_sequential"],
    "olist_order_reviews_dataset.csv": ["review_id"],
    "olist_orders_dataset.csv": ["order_id"],
    "olist_products_dataset.csv": ["product_id"],
    "olist_sellers_dataset.csv": ["seller_id"],
    "product_category_name_translation.csv": ["product_category_name"],
}

# Foreign key checks: (child_file, child_col, parent_file, parent_col)
FOREIGN_KEY_CHECKS: list[tuple[str, str, str, str]] = [
    ("olist_orders_dataset.csv", "customer_id", "olist_customers_dataset.csv", "customer_id"),
    ("olist_order_items_dataset.csv", "order_id", "olist_orders_dataset.csv", "order_id"),
    ("olist_order_items_dataset.csv", "product_id", "olist_products_dataset.csv", "product_id"),
    ("olist_order_items_dataset.csv", "seller_id", "olist_sellers_dataset.csv", "seller_id"),
    ("olist_order_payments_dataset.csv", "order_id", "olist_orders_dataset.csv", "order_id"),
    ("olist_order_reviews_dataset.csv", "order_id", "olist_orders_dataset.csv", "order_id"),
    (
        "olist_products_dataset.csv",
        "product_category_name",
        "product_category_name_translation.csv",
        "product_category_name",
    ),
]


def profile_tables() -> tuple[dict[str, pd.DataFrame], list[dict]]:
    """Load and profile every CSV in data/raw/."""
    tables: dict[str, pd.DataFrame] = {}
    profiles: list[dict] = []

    for csv_path in sorted(RAW_DIR.glob("*.csv")):
        df = pd.read_csv(csv_path)
        tables[csv_path.name] = df

        key_cols = CANDIDATE_KEYS.get(csv_path.name, [])
        key_unique_count = int(df.drop_duplicates(subset=key_cols).shape[0]) if key_cols else None
        is_key_unique = (key_unique_count == len(df)) if key_cols else None

        null_summary = {
            col: {
                "null_count": int(df[col].isna().sum()),
                "null_pct": round(float(df[col].isna().mean() * 100), 2),
                "dtype": str(df[col].dtype),
                "nunique": int(df[col].nunique(dropna=True)),
            }
            for col in df.columns
        }

        profile = {
            "file": csv_path.name,
            "rows": len(df),
            "columns": int(df.shape[1]),
            "exact_duplicate_rows": int(df.duplicated().sum()),
            "candidate_key": key_cols,
            "candidate_key_unique_rows": key_unique_count,
            "is_candidate_key_unique": is_key_unique,
            "columns_profile": null_summary,
        }
        profiles.append(profile)

        print(f"\n=== {csv_path.name} ===")
        print(
            f"Rows: {profile['rows']:,} | Cols: {profile['columns']} | "
            f"Exact dupes: {profile['exact_duplicate_rows']:,} | "
            f"Key {key_cols} unique: {is_key_unique} ({key_unique_count:,}/{len(df):,})"
        )
        for col, info in null_summary.items():
            if info["null_count"] > 0:
                print(
                    f"  - {col} ({info['dtype']}): {info['null_count']:,} nulls "
                    f"({info['null_pct']}%), {info['nunique']:,} unique"
                )

    return tables, profiles


def check_referential_integrity(tables: dict[str, pd.DataFrame]) -> list[dict]:
    """Check orphan foreign key counts between related tables."""
    print("\n=== Foreign Key / Referential Integrity Checks ===")
    results: list[dict] = []
    for child_file, child_col, parent_file, parent_col in FOREIGN_KEY_CHECKS:
        child_series = tables[child_file][child_col].dropna()
        parent_set = set(tables[parent_file][parent_col].dropna().unique())
        orphan_mask = ~child_series.isin(parent_set)
        orphan_rows = int(orphan_mask.sum())
        orphan_distinct = int(child_series[orphan_mask].nunique())
        entry = {
            "child": f"{child_file}.{child_col}",
            "parent": f"{parent_file}.{parent_col}",
            "non_null_child_rows": len(child_series),
            "orphan_rows": orphan_rows,
            "orphan_distinct_values": orphan_distinct,
        }
        results.append(entry)
        print(
            f"  {entry['child']} -> {entry['parent']}: "
            f"{orphan_rows:,} orphan rows ({orphan_distinct:,} distinct missing keys)"
        )
    return results


def compute_business_baseline(tables: dict[str, pd.DataFrame]) -> dict:
    """Compute baseline metrics on raw Olist data for Stage 1 verification."""
    orders = tables["olist_orders_dataset.csv"].copy()
    items = tables["olist_order_items_dataset.csv"]
    payments = tables["olist_order_payments_dataset.csv"]
    customers = tables["olist_customers_dataset.csv"]

    for col in [
        "order_purchase_timestamp",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]:
        orders[col] = pd.to_datetime(orders[col], errors="coerce")

    delivered = orders[orders["order_status"] == "delivered"].dropna(
        subset=["order_delivered_customer_date", "order_estimated_delivery_date"]
    )
    late_mask = (
        delivered["order_delivered_customer_date"] > delivered["order_estimated_delivery_date"]
    )
    delivery_days = (
        delivered["order_delivered_customer_date"] - delivered["order_purchase_timestamp"]
    ).dt.total_seconds() / 86400.0

    baseline = {
        "total_orders": len(orders),
        "unique_customers_by_unique_id": int(customers["customer_unique_id"].nunique()),
        "order_purchase_min": str(orders["order_purchase_timestamp"].min()),
        "order_purchase_max": str(orders["order_purchase_timestamp"].max()),
        "order_status_counts": {str(k): int(v) for k, v in orders["order_status"].value_counts().items()},
        "total_order_items": len(items),
        "total_item_price_brl": round(float(items["price"].sum()), 2),
        "total_freight_brl": round(float(items["freight_value"].sum()), 2),
        "total_payment_brl": round(float(payments["payment_value"].sum()), 2),
        "delivered_orders_evaluated": len(delivered),
        "late_delivery_count": int(late_mask.sum()),
        "late_delivery_pct": round(float(late_mask.mean() * 100), 2),
        "avg_delivery_days": round(float(delivery_days.mean()), 2),
    }

    print("\n=== Baseline Business Metrics ===")
    print(f"Date range: {baseline['order_purchase_min']} -> {baseline['order_purchase_max']}")
    print(
        f"Total orders: {baseline['total_orders']:,} | "
        f"Unique repeat-tracked customers: {baseline['unique_customers_by_unique_id']:,}"
    )
    print(
        f"Items price sum: R$ {baseline['total_item_price_brl']:,.2f} | "
        f"Freight sum: R$ {baseline['total_freight_brl']:,.2f} | "
        f"Payments sum: R$ {baseline['total_payment_brl']:,.2f}"
    )
    print(
        f"Late deliveries: {baseline['late_delivery_count']:,} / "
        f"{baseline['delivered_orders_evaluated']:,} ({baseline['late_delivery_pct']}%) | "
        f"Avg delivery time: {baseline['avg_delivery_days']} days"
    )
    return baseline


def main() -> None:
    DOCS_DIR.mkdir(parents=True, exist_ok=True)
    tables, profiles = profile_tables()
    fk_results = check_referential_integrity(tables)
    baseline = compute_business_baseline(tables)

    summary = {
        "tables": profiles,
        "foreign_key_checks": fk_results,
        "business_baseline": baseline,
    }
    out_path = DOCS_DIR / "exploration_summary.json"
    out_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(f"\nSaved exploration summary to {out_path.relative_to(PROJECT_ROOT)}")


if __name__ == "__main__":
    main()
