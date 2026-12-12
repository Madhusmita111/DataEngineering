"""Stage 4A: Load Gold Parquet tables into local DuckDB or PostgreSQL warehouse."""

from __future__ import annotations

import argparse
import logging
import os
import sqlite3
import sys
from pathlib import Path

import pyarrow.dataset as ds

from ingestion.config import GOLD_DIR, WAREHOUSE_DIR

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("load_warehouse")

GOLD_TABLES = [
    "dim_customer",
    "dim_seller",
    "dim_product",
    "dim_date",
    "fact_orders",
    "fact_order_items",
]


def load_to_duckdb(
    gold_dir: Path = GOLD_DIR,
    db_path: Path = WAREHOUSE_DIR / "ecommerce.duckdb",
) -> dict[str, int]:
    """Load Gold Hive-partitioned Parquet datasets into DuckDB raw_gold schema."""
    import duckdb

    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(db_path))
    counts: dict[str, int] = {}
    try:
        conn.execute("CREATE SCHEMA IF NOT EXISTS raw_gold;")
        conn.execute("CREATE SCHEMA IF NOT EXISTS monitoring;")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS monitoring.pipeline_run_logs (
                run_id VARCHAR,
                pipeline_name VARCHAR,
                stage VARCHAR,
                status VARCHAR,
                records_processed BIGINT,
                records_quarantined BIGINT,
                quarantine_pct DOUBLE,
                duration_sec DOUBLE,
                error_message VARCHAR,
                executed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
        )

        for table_name in GOLD_TABLES:
            table_dir = gold_dir / table_name
            if not table_dir.exists():
                raise FileNotFoundError(f"Gold table directory missing: {table_dir}")

            arrow_table = ds.dataset(str(table_dir), format="parquet", partitioning="hive").to_table()
            conn.register("_tmp_arrow", arrow_table)
            conn.execute(f"CREATE OR REPLACE TABLE raw_gold.{table_name} AS SELECT * FROM _tmp_arrow;")
            conn.unregister("_tmp_arrow")
            row_count = conn.execute(f"SELECT COUNT(*) FROM raw_gold.{table_name};").fetchone()[0]
            counts[table_name] = int(row_count)
            logger.info("DuckDB raw_gold.%-18s | rows=%d", table_name, row_count)
        return counts
    finally:
        conn.close()


def load_to_postgres(gold_dir: Path = GOLD_DIR) -> dict[str, int]:
    """Load Gold Parquet datasets into PostgreSQL raw_gold schema."""
    import psycopg2
    from psycopg2.extras import execute_values

    host = os.getenv("POSTGRES_HOST", "localhost")
    port = int(os.getenv("POSTGRES_PORT", "5432"))
    dbname = os.getenv("POSTGRES_DB", "ecommerce")
    user = os.getenv("POSTGRES_USER", "de_user")
    password = os.getenv("POSTGRES_PASSWORD", "de_password")

    conn = psycopg2.connect(host=host, port=port, dbname=dbname, user=user, password=password)
    counts: dict[str, int] = {}
    try:
        with conn, conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS raw_gold;")
            cur.execute("CREATE SCHEMA IF NOT EXISTS monitoring;")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS monitoring.pipeline_run_logs (
                    run_id TEXT,
                    pipeline_name TEXT,
                    stage TEXT,
                    status TEXT,
                    records_processed BIGINT,
                    records_quarantined BIGINT,
                    quarantine_pct DOUBLE PRECISION,
                    duration_sec DOUBLE PRECISION,
                    error_message TEXT,
                    executed_at TIMESTAMPTZ DEFAULT NOW()
                );
                """
            )
            for table_name in GOLD_TABLES:
                table_dir = gold_dir / table_name
                df = ds.dataset(str(table_dir), format="parquet", partitioning="hive").to_table().to_pandas()
                cols = list(df.columns)
                col_defs = ", ".join(f'"{c}" TEXT' for c in cols)
                cur.execute(f'DROP TABLE IF EXISTS raw_gold."{table_name}" CASCADE;')
                cur.execute(f'CREATE TABLE raw_gold."{table_name}" ({col_defs});')
                rows = [tuple(None if v is None else str(v) for v in row) for row in df.itertuples(index=False, name=None)]
                insert_sql = f'INSERT INTO raw_gold."{table_name}" ({", ".join(cols)}) VALUES %s'
                execute_values(cur, insert_sql, rows, page_size=5000)
                counts[table_name] = len(rows)
                logger.info("Postgres raw_gold.%-18s | rows=%d", table_name, len(rows))
        return counts
    finally:
        conn.close()


def load_to_sqlite(
    gold_dir: Path = GOLD_DIR,
    db_path: Path = WAREHOUSE_DIR / "ecommerce.sqlite",
) -> dict[str, int]:
    """Load Gold Parquet datasets into stdlib SQLite with monitoring & BI views."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path))
    counts: dict[str, int] = {}
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS pipeline_run_logs (
                run_id TEXT,
                pipeline_name TEXT,
                stage TEXT,
                status TEXT,
                records_processed INTEGER,
                records_quarantined INTEGER,
                quarantine_pct REAL,
                duration_sec REAL,
                error_message TEXT,
                executed_at TEXT
            );
            """
        )
        for table_name in GOLD_TABLES:
            table_dir = gold_dir / table_name
            if not table_dir.exists():
                raise FileNotFoundError(f"Gold table directory missing: {table_dir}")
            pdf = (
                ds.dataset(str(table_dir), format="parquet", partitioning="hive")
                .to_table()
                .to_pandas()
            )
            pdf.to_sql(table_name, conn, if_exists="replace", index=False)
            counts[table_name] = len(pdf)
            logger.info("SQLite %-18s | rows=%d", table_name, len(pdf))

        _create_sqlite_views(conn)
        conn.commit()
        return counts
    finally:
        conn.close()


def _create_sqlite_views(conn: sqlite3.Connection) -> None:
    """Create analytical views in SQLite matching sql/analytics_views.sql."""
    views_sql = """
    CREATE VIEW IF NOT EXISTS vw_source_system_summary AS
    SELECT
        source_system,
        COUNT(DISTINCT order_id) AS total_orders,
        ROUND(SUM(payment_total_brl), 2) AS total_payment_brl,
        ROUND(AVG(payment_total_brl), 2) AS avg_order_value_brl
    FROM fact_orders
    GROUP BY source_system;

    CREATE VIEW IF NOT EXISTS vw_monthly_revenue_trend AS
    SELECT
        order_year AS year,
        order_month AS month,
        source_system,
        COUNT(DISTINCT order_id) AS total_orders,
        ROUND(SUM(items_subtotal_brl), 2) AS item_revenue_brl,
        ROUND(SUM(freight_total_brl), 2) AS freight_revenue_brl,
        ROUND(SUM(payment_total_brl), 2) AS total_payment_brl
    FROM fact_orders
    GROUP BY order_year, order_month, source_system;

    CREATE VIEW IF NOT EXISTS vw_top_categories AS
    SELECT
        p.product_category_en,
        COUNT(DISTINCT oi.order_id) AS total_orders,
        COUNT(*) AS units_sold,
        ROUND(SUM(oi.price_brl), 2) AS gross_revenue_brl,
        ROUND(SUM(oi.item_total_brl), 2) AS total_gmv_brl
    FROM fact_order_items oi
    JOIN dim_product p ON oi.product_id = p.product_id
    GROUP BY p.product_category_en
    ORDER BY total_gmv_brl DESC;

    CREATE VIEW IF NOT EXISTS vw_orders_by_state AS
    SELECT
        c.customer_state,
        COUNT(DISTINCT o.order_id) AS total_orders,
        COUNT(DISTINCT o.customer_unique_id) AS unique_customers,
        ROUND(SUM(o.payment_total_brl), 2) AS total_revenue_brl
    FROM fact_orders o
    JOIN dim_customer c ON o.customer_id = c.customer_id
    GROUP BY c.customer_state
    ORDER BY total_orders DESC;

    CREATE VIEW IF NOT EXISTS vw_delivery_sla_by_state AS
    SELECT
        customer_state,
        COUNT(*) AS delivered_orders,
        SUM(CASE WHEN is_late_delivery = 1 THEN 1 ELSE 0 END) AS late_orders,
        ROUND(100.0 * SUM(CASE WHEN is_late_delivery = 1 THEN 1 ELSE 0 END) / COUNT(*), 2) AS late_delivery_pct,
        ROUND(AVG(delivery_days), 2) AS avg_delivery_days
    FROM fact_orders
    WHERE order_status = 'delivered' AND delivery_days IS NOT NULL
    GROUP BY customer_state;
    """
    conn.executescript(views_sql)


def main() -> int:
    parser = argparse.ArgumentParser(description="Load Gold Parquet tables into Warehouse.")
    parser.add_argument(
        "--target",
        choices=["duckdb", "postgres", "sqlite"],
        default=os.getenv("WAREHOUSE_TARGET", "sqlite"),
    )
    args = parser.parse_args()

    try:
        if args.target == "duckdb":
            load_to_duckdb()
        elif args.target == "sqlite":
            load_to_sqlite()
        else:
            load_to_postgres()
        return 0
    except (FileNotFoundError, ImportError, OSError, RuntimeError, ValueError) as exc:
        logger.error("Warehouse load failed: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
