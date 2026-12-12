# Data Dictionary & Business Metrics

## 1. Core Business Metrics

| Metric | Definition / Formula | Baseline (Raw Olist Batch) |
| :--- | :--- | :--- |
| **Order Count** | Distinct `order_id` in `fact_orders` | 99,441 orders (2016-09-04 to 2018-10-17) |
| **Unique Customers** | Distinct `customer_unique_id` | 96,096 unique customers |
| **Item Revenue (GMV)** | `SUM(price)` across `fact_order_items` | R\$ 13,591,643.70 |
| **Freight Revenue** | `SUM(freight_value)` across `fact_order_items` | R\$ 2,251,909.54 |
| **Total Payment Value** | `SUM(payment_value)` across `olist_order_payments` | R\$ 16,008,872.12 |
| **Late Delivery Rate (%)** | `COUNT(delivered where delivered_customer_date > estimated_delivery_date) / COUNT(delivered with non-null dates)` | 8.11% (7,826 / 96,470) |
| **Average Delivery Time (Days)** | `AVG((order_delivered_customer_date - order_purchase_timestamp) in seconds / 86400)` | 12.56 days |

## 2. Quarantine & Data Quality Rules (Planned for Stage 3 & Stage 7)

Records failing validation rules are routed to `quarantine/` with `quarantine_reason` and `quarantined_at` metadata instead of failing silently or polluting Gold tables:

- **Orders**: null `order_id` or `customer_id`, unknown `order_status`, or `order_status = 'delivered'` with null `order_delivered_customer_date` (8 rows in raw Olist).
- **Order Items**: `price <= 0` or `freight_value < 0` or missing `order_id` / `product_id` / `seller_id`.
- **Payments**: `payment_value < 0` or `payment_installments < 0`.
- **Products**: negative weight/dimensions or missing dimensions when required.
- **Source Separation**: Every record in Gold includes `source_system` (`olist_batch` vs `kinesis_stream`) so historical Olist analytics remain strictly separable from simulated live orders.
