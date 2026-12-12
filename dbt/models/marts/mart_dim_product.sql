select
    p.*,
    coalesce(cp.units_sold, 0) as category_total_units_sold,
    coalesce(cp.total_gmv_brl, 0.0) as category_total_gmv_brl
from {{ ref('stg_products') }} as p
left join {{ ref('int_category_performance') }} as cp
    on p.product_category_en = cp.product_category_en
