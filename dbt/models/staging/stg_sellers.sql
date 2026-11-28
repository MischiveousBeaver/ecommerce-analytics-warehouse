select
    seller_id,
    seller_zip_code_prefix              as zip_code_prefix,
    {{ normalize_text('seller_city') }} as city,
    seller_state                        as state,
    business_date                       as first_seen_date,
    staged_at
from {{ source('olist', 'sellers') }}
