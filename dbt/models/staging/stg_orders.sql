-- The latest known version of each order, plus how many versions it went through.
with ranked as (
    select
        *,
        row_number() over (partition by order_id order by effective_date desc) as version_rank,
        count(*) over (partition by order_id)                                   as version_count,
        min(effective_date) over (partition by order_id)                        as first_seen_date
    from {{ ref('stg_orders__versions') }}
)

select
    order_id,
    customer_id,
    order_status,
    purchase_at,
    approved_at,
    delivered_carrier_at,
    delivered_customer_at,
    estimated_delivery_date,
    effective_date as last_changed_date,
    first_seen_date,
    version_count,
    staged_at
from ranked
where version_rank = 1
