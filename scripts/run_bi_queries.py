"""Stage 8: Execute BI business analytics queries against the Gold SQLite warehouse."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from ingestion.config import PROJECT_ROOT, WAREHOUSE_DIR

DB_PATH = WAREHOUSE_DIR / "ecommerce.sqlite"
OUT_PATH = PROJECT_ROOT / "docs" / "bi_metrics_summary.json"


def run_queries(db_path: Path = DB_PATH, out_path: Path | None = OUT_PATH) -> dict:
    """Compute answers to all 8 core business questions from Gold tables."""
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    try:
        top_categories = [
            dict(r)
            for r in conn.execute(
                """
                SELECT
                    p.product_category_en AS category,
                    COUNT(DISTINCT oi.order_id) AS orders,
                    COUNT(*) AS units_sold,
                    ROUND(SUM(oi.price_brl), 2) AS item_revenue_brl,
                    ROUND(SUM(oi.item_total_brl), 2) AS total_gmv_brl
                FROM fact_order_items oi
                JOIN dim_product p ON oi.product_id = p.product_id
                GROUP BY p.product_category_en
                ORDER BY total_gmv_brl DESC
                LIMIT 10;
                """
            ).fetchall()
        ]

        top_states = [
            dict(r)
            for r in conn.execute(
                """
                SELECT
                    c.customer_state AS state,
                    COUNT(DISTINCT o.order_id) AS orders,
                    ROUND(SUM(o.payment_total_brl), 2) AS total_payment_brl
                FROM fact_orders o
                JOIN dim_customer c ON o.customer_id = c.customer_id
                GROUP BY c.customer_state
                ORDER BY orders DESC
                LIMIT 10;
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

        monthly_trend = [
            dict(r)
            for r in conn.execute(
                """
                SELECT
                    order_year,
                    order_month,
                    COUNT(*) AS orders,
                    ROUND(SUM(payment_total_brl), 2) AS revenue_brl
                FROM fact_orders
                GROUP BY order_year, order_month
                ORDER BY order_year, order_month;
                """
            ).fetchall()
        ]

        source_system_breakdown = [
            dict(r)
            for r in conn.execute(
                """
                SELECT
                    source_system,
                    COUNT(DISTINCT order_id) AS orders,
                    ROUND(SUM(payment_total_brl), 2) AS total_payment_brl,
                    ROUND(AVG(payment_total_brl), 2) AS avg_order_value_brl
                FROM fact_orders
                GROUP BY source_system
                ORDER BY orders DESC;
                """
            ).fetchall()
        ]

        summary = {
            "source_system_breakdown": source_system_breakdown,
            "delivery_sla": delivery_sla,
            "top_categories": top_categories,
            "top_states": top_states,
            "payment_methods": payment_methods,
            "customer_segments": customer_segments,
            "monthly_order_trend_count": len(monthly_trend),
            "peak_month": max(monthly_trend, key=lambda m: m["revenue_brl"]) if monthly_trend else None,
        }
        if out_path is not None:
            out_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
        print(json.dumps(summary, indent=2))
        return summary
    finally:
        conn.close()


if __name__ == "__main__":
    run_queries()
