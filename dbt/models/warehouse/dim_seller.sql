-- Type 1: Olist publishes one address per seller, so there is no history to keep.
with first_sale as (
    select items.seller_id, min(orders.purchase_at)::date as first_sale_date
    from {{ ref('stg_order_items') }} as items
    join {{ ref('stg_orders') }} as orders using (order_id)
    group by items.seller_id
)

select
    {{ surrogate_key(['sellers.seller_id']) }} as seller_key,
    sellers.seller_id,
    sellers.zip_code_prefix,
    sellers.city,
    sellers.state,
    states.state_name,
    states.region,
    geo.latitude,
    geo.longitude,
    first_sale.first_sale_date
from {{ ref('stg_sellers') }} as sellers
left join {{ ref('brazil_states') }} as states on states.state = sellers.state
left join {{ ref('stg_geolocation') }} as geo on geo.zip_code_prefix = sellers.zip_code_prefix
left join first_sale on first_sale.seller_id = sellers.seller_id
