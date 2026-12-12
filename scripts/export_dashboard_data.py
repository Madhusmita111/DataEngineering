"""Export verified Gold, Quarantine, and Audit metrics to dashboard-app/data/dashboard_data.json."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pyarrow.dataset as ds

from ingestion.config import PROJECT_ROOT, QUARANTINE_DIR, WAREHOUSE_DIR

OUT_PATH = PROJECT_ROOT / "dashboard-app" / "data" / "dashboard_data.json"


def export_dashboard_json(
    db_path: Path = WAREHOUSE_DIR / "ecommerce.sqlite",
    out_path: Path = OUT_PATH,
) -> dict:
    """Query Gold SQLite warehouse and DQ/audit logs to build static dashboard payload."""
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    try:
        source_systems = [
            dict(r)
            for r in conn.execute("SELECT * FROM vw_source_system_summary ORDER BY total_orders DESC;").fetchall()
        ]
        monthly_trend = [
            dict(r)
            for r in conn.execute(
                """
                SELECT
                    printf('%04d-%02d', year, month) AS period,
                    year,
                    month,
                    source_system,
                    total_orders,
                    item_revenue_brl,
                    freight_revenue_brl,
                    total_payment_brl
                FROM vw_monthly_revenue_trend
                ORDER BY year, month, source_system;
                """
            ).fetchall()
        ]
        top_categories = [
            dict(r)
            for r in conn.execute("SELECT * FROM vw_top_categories LIMIT 12;").fetchall()
        ]
        states = [
            dict(r)
            for r in conn.execute(
                """
                SELECT
                    s.customer_state AS state,
                    s.total_orders,
                    s.unique_customers,
                    s.total_revenue_brl,
                    COALESCE(d.late_delivery_pct, 0.0) AS late_delivery_pct,
                    COALESCE(d.avg_delivery_days, 0.0) AS avg_delivery_days
                FROM vw_orders_by_state s
                LEFT JOIN vw_delivery_sla_by_state d ON s.customer_state = d.customer_state
                ORDER BY s.total_orders DESC;
                """
            ).fetchall()
        ]
        payment_methods = [
            dict(r)
            for r in conn.execute(
                """
                SELECT
                    primary_payment_type,
                    COUNT(*) AS order_count,
                    ROUND(SUM(payment_total_brl), 2) AS total_payment_brl,
                    ROUND(AVG(max_installments), 2) AS avg_max_installments
                FROM fact_orders
                GROUP BY primary_payment_type
                ORDER BY order_count DESC;
                """
            ).fetchall()
        ]
        customer_segments = [
            dict(r)
            for r in conn.execute(
                """
                WITH rfm AS (
                    SELECT
                        customer_unique_id,
                        COUNT(DISTINCT order_id) AS lifetime_orders,
                        SUM(payment_total_brl) AS lifetime_spend_brl
                    FROM fact_orders
                    WHERE order_status NOT IN ('canceled', 'unavailable')
                    GROUP BY customer_unique_id
                ),
                segmented AS (
                    SELECT
                        customer_unique_id,
                        lifetime_spend_brl,
                        CASE
                            WHEN lifetime_orders >= 3 OR lifetime_spend_brl >= 1000 THEN 'vip'
                            WHEN lifetime_orders = 2 THEN 'repeat'
                            ELSE 'one_time'
                        END AS customer_segment
                    FROM rfm
                )
                SELECT
                    customer_segment,
                    COUNT(*) AS unique_customers,
                    ROUND(SUM(lifetime_spend_brl), 2) AS segment_revenue_brl,
                    ROUND(AVG(lifetime_spend_brl), 2) AS avg_ltv_brl
                FROM segmented
                GROUP BY customer_segment
                ORDER BY segment_revenue_brl DESC;
                """
            ).fetchall()
        ]
        delivery_sla = dict(
            conn.execute(
                """
                SELECT
                    COUNT(*) AS delivered_orders,
                    SUM(CASE WHEN is_late_delivery = 1 THEN 1 ELSE 0 END) AS late_orders,
                    ROUND(100.0 * SUM(CASE WHEN is_late_delivery = 1 THEN 1 ELSE 0 END) / COUNT(*), 2) AS late_delivery_pct,
                    ROUND(AVG(delivery_days), 2) AS avg_delivery_days
                FROM fact_orders
                WHERE order_status = 'delivered';
                """
            ).fetchone()
        )
        pipeline_logs = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM pipeline_run_logs ORDER BY rowid DESC LIMIT 14;"
            ).fetchall()
        ]
    finally:
        conn.close()

    dq_reports = sorted(QUARANTINE_DIR.glob("_dq_report_*.json"))
    dq_report = json.loads(dq_reports[-1].read_text(encoding="utf-8")) if dq_reports else {}

    quarantine_sample = []
    q_orders_dir = QUARANTINE_DIR / "orders"
    if q_orders_dir.exists() and any(q_orders_dir.rglob("*.parquet")):
        qdf = ds.dataset(str(q_orders_dir), format="parquet", partitioning="hive").to_table().to_pandas()
        for col in qdf.select_dtypes(include=["datetime64[ns]", "datetimetz"]).columns:
            qdf[col] = qdf[col].astype(str)
        quarantine_sample = qdf[
            ["order_id", "customer_id", "order_status", "quarantine_reason"]
        ].head(10).to_dict(orient="records")

    payload = {
        "source_systems": source_systems,
        "delivery_sla": delivery_sla,
        "monthly_trend": monthly_trend,
        "top_categories": top_categories,
        "states": states,
        "payment_methods": payment_methods,
        "customer_segments": customer_segments,
        "pipeline_logs": pipeline_logs,
        "dq_report": dq_report,
        "quarantine_sample": quarantine_sample,
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    print(f"Exported dashboard data to {out_path}")
    return payload


if __name__ == "__main__":
    export_dashboard_json()
