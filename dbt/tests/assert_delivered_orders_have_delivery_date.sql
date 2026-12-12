-- Ensure delivered orders in Gold always have a delivery timestamp and non-negative delivery_days
select
    order_id,
    order_status,
    order_delivered_customer_date,
    delivery_days
from {{ ref('mart_fact_orders') }}
where order_status = 'delivered'
  and (order_delivered_customer_date is null or delivery_days < 0)
