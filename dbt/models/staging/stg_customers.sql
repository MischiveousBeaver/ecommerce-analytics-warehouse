-- customer_id is a per-order id; customer_unique_id is the actual person.
select
    customer_id,
    customer_unique_id,
    customer_zip_code_prefix            as zip_code_prefix,
    {{ normalize_text('customer_city') }} as city,
    customer_state                      as state,
    business_date                       as first_seen_date,
    staged_at
from {{ source('olist', 'customers') }}
