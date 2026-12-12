{{
    config(
        materialized='incremental',
        unique_key='order_id'
    )
}}

select
    order_id,
    customer_id,
    customer_unique_id,
    customer_state,
    order_date_key,
    order_status,
    source_system,
    order_purchase_timestamp,
    order_approved_at,
    order_delivered_carrier_date,
    order_delivered_customer_date,
    order_estimated_delivery_date,
    item_count,
    items_subtotal_brl,
    freight_total_brl,
    payment_total_brl,
    primary_payment_type,
    max_installments,
    avg_review_score,
    delivery_days,
    is_late_delivery,
    order_year,
    order_month
from {{ ref('stg_orders') }}

{% if is_incremental() %}
where order_purchase_timestamp >= (
    select coalesce(max(order_purchase_timestamp), timestamp '1900-01-01 00:00:00')
    from {{ this }}
)
{% endif %}
