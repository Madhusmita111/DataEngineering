# Power BI Dashboard & Analytics Guide

## Connecting Power BI Desktop

### Option A: PostgreSQL / Redshift (Recommended with Docker)
1. Start the local Postgres warehouse:
   ```powershell
   docker compose -f infrastructure/docker-compose.yml up -d postgres-warehouse
   python -m sql.load_warehouse --target postgres
   dbt run --project-dir dbt --profiles-dir dbt --target postgres
   ```
2. In Power BI Desktop: **Get Data -> PostgreSQL database**
   - Server: `localhost:5432`
   - Database: `ecommerce`
   - Load tables from `analytics_marts` (`mart_fact_orders`, `mart_fact_order_items`, `mart_dim_customer`, `mart_dim_product`, `mart_dim_seller`, `mart_dim_date`, `mart_daily_kpis`) or the views in [analytics_views.sql](file:///e:/DataEngineering/sql/analytics_views.sql).

### Option B: Direct Parquet / SQLite (Zero-Docker)
1. In Power BI Desktop: **Get Data -> Folder / Parquet** pointing to `data/gold/` (or connect via ODBC to `data/warehouse/ecommerce.sqlite`).

## Core DAX Measures

```dax
Total Revenue (BRL) = SUM(mart_fact_orders[payment_total_brl])
Total Orders = DISTINCTCOUNT(mart_fact_orders[order_id])
Late Delivery % =
DIVIDE(
    CALCULATE(COUNTROWS(mart_fact_orders), mart_fact_orders[is_late_delivery] = TRUE(), mart_fact_orders[order_status] = "delivered"),
    CALCULATE(COUNTROWS(mart_fact_orders), mart_fact_orders[order_status] = "delivered")
)
Avg Delivery Days = AVERAGE(mart_fact_orders[delivery_days])
```
