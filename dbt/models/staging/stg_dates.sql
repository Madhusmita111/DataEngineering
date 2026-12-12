select
    date_key,
    full_date,
    year,
    quarter,
    month,
    month_name,
    day_of_month,
    day_of_week,
    is_weekend
from {{ source('raw_gold', 'dim_date') }}
