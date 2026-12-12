select
    order_id,
    order_item_id,
    product_id,
    seller_id,
    order_date_key,
    order_status,
    source_system,
    shipping_limit_date,
    price_brl,
    freight_value_brl,
    item_total_brl
from {{ ref('stg_order_items') }}
