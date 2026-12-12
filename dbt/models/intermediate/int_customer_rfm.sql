with customer_orders as (
    select
        customer_unique_id,
        count(distinct order_id) as lifetime_orders,
        round(sum(payment_total_brl), 2) as lifetime_spend_brl,
        round(avg(payment_total_brl), 2) as avg_order_value_brl,
        min(order_purchase_timestamp) as first_order_at,
        max(order_purchase_timestamp) as last_order_at
    from {{ ref('stg_orders') }}
    where order_status not in ('canceled', 'unavailable')
    group by customer_unique_id
)

select
    customer_unique_id,
    lifetime_orders,
    lifetime_spend_brl,
    avg_order_value_brl,
    first_order_at,
    last_order_at,
    case
        when lifetime_orders >= 3 or lifetime_spend_brl >= 1000 then 'vip'
        when lifetime_orders = 2 then 'repeat'
        else 'one_time'
    end as customer_segment
from customer_orders
