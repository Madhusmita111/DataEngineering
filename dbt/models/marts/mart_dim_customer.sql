select
    c.customer_id,
    c.customer_unique_id,
    c.customer_zip_code_prefix,
    c.customer_city,
    c.customer_state,
    c.customer_lat,
    c.customer_lng,
    coalesce(r.lifetime_orders, 0) as lifetime_orders,
    coalesce(r.lifetime_spend_brl, 0.0) as lifetime_spend_brl,
    coalesce(r.avg_order_value_brl, 0.0) as avg_order_value_brl,
    coalesce(r.customer_segment, 'no_completed_orders') as customer_segment
from {{ ref('stg_customers') }} as c
left join {{ ref('int_customer_rfm') }} as r
    on c.customer_unique_id = r.customer_unique_id
