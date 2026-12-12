select
    d.full_date,
    d.year,
    d.month,
    o.source_system,
    count(distinct o.order_id) as total_orders,
    count(distinct o.customer_unique_id) as unique_customers,
    round(sum(o.items_subtotal_brl), 2) as total_item_revenue_brl,
    round(sum(o.freight_total_brl), 2) as total_freight_brl,
    round(sum(o.payment_total_brl), 2) as total_payment_brl,
    round(avg(o.delivery_days), 2) as avg_delivery_days,
    sum(case when o.is_late_delivery then 1 else 0 end) as late_deliveries,
    round(
        100.0 * sum(case when o.is_late_delivery then 1 else 0 end)
        / nullif(sum(case when o.order_status = 'delivered' then 1 else 0 end), 0),
        2
    ) as late_delivery_pct
from {{ ref('mart_fact_orders') }} as o
inner join {{ ref('mart_dim_date') }} as d
    on o.order_date_key = d.date_key
group by d.full_date, d.year, d.month, o.source_system
