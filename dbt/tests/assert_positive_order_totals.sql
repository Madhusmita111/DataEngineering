-- Ensure no order has negative monetary amounts
select
    order_id,
    items_subtotal_brl,
    freight_total_brl,
    payment_total_brl
from {{ ref('mart_fact_orders') }}
where items_subtotal_brl < 0
   or freight_total_brl < 0
   or payment_total_brl < 0
