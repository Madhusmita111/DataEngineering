with joined_items as (
    select
        p.product_category_en,
        oi.order_id,
        oi.price_brl,
        oi.freight_value_brl,
        oi.item_total_brl,
        o.order_status,
        o.is_late_delivery,
        o.avg_review_score
    from {{ ref('stg_order_items') }} as oi
    inner join {{ ref('stg_products') }} as p
        on oi.product_id = p.product_id
    inner join {{ ref('stg_orders') }} as o
        on oi.order_id = o.order_id
)

select
    product_category_en,
    count(distinct order_id) as order_count,
    count(*) as units_sold,
    round(sum(price_brl), 2) as gross_item_revenue_brl,
    round(sum(freight_value_brl), 2) as total_freight_brl,
    round(sum(item_total_brl), 2) as total_gmv_brl,
    round(avg(avg_review_score), 2) as avg_review_score,
    round(
        100.0 * sum(case when is_late_delivery then 1 else 0 end) / nullif(count(*), 0),
        2
    ) as late_item_pct
from joined_items
group by product_category_en
