select
    seller_id,
    seller_zip_code_prefix,
    seller_city,
    seller_state,
    seller_lat,
    seller_lng
from {{ source('raw_gold', 'dim_seller') }}
