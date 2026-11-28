-- One row per order: item totals, plus the primary seller and product (the ones carrying the
-- most value), used wherever an order needs a single seller or category.
with items as (
    select * from {{ ref('stg_order_items') }}
),

seller_value as (
    select order_id, seller_id, sum(price) as seller_items_value
    from items
    group by order_id, seller_id
),

primary_seller as (
    select distinct on (order_id) order_id, seller_id as primary_seller_id
    from seller_value
    order by order_id, seller_items_value desc, seller_id
),

primary_product as (
    select distinct on (order_id) order_id, product_id as primary_product_id
    from items
    order by order_id, price desc, order_item_id
)

select
    items.order_id,
    count(*)                            as item_count,
    count(distinct items.seller_id)     as seller_count,
    count(distinct items.product_id)    as product_count,
    sum(items.price)                    as items_value,
    sum(items.freight_value)            as freight_value,
    max(items.staged_at)                as max_staged_at,
    primary_seller.primary_seller_id,
    primary_product.primary_product_id
from items
join primary_seller using (order_id)
join primary_product using (order_id)
group by items.order_id, primary_seller.primary_seller_id, primary_product.primary_product_id
