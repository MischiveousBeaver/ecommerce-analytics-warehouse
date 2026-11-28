-- Transaction fact at the finest grain: one row per item in an order. Items never change once
-- placed, so each run only appends items staged since the last run.
{{
    config(
        materialized='incremental',
        unique_key='order_item_key',
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns',
        indexes=[
            {'columns': ['order_item_key'], 'unique': True},
            {'columns': ['order_id']},
            {'columns': ['purchase_date']},
        ]
    )
}}

with items as (
    select *
    from {{ ref('stg_order_items') }}
    {% if is_incremental() %}
    where staged_at > (select coalesce(max(staged_at), '1900-01-01'::timestamptz) from {{ this }})
    {% endif %}
)

select
    {{ surrogate_key(['items.order_id', 'items.order_item_id']) }}  as order_item_key,
    items.order_id,
    items.order_item_id,
    {{ surrogate_key(['items.product_id']) }}                       as product_key,
    {{ surrogate_key(['items.seller_id']) }}                        as seller_key,
    dims.customer_sk,
    orders.purchase_at::date                                        as purchase_date,
    items.shipping_limit_at,
    items.price,
    items.freight_value,
    items.price + items.freight_value                               as item_total,
    round(items.freight_value / items.price, 4)                     as freight_ratio,
    items.staged_at
from items
join {{ ref('stg_orders') }} as orders using (order_id)
join {{ ref('stg_customers') }} as customers using (customer_id)
join {{ ref('dim_customer') }} as dims
    on dims.customer_unique_id = customers.customer_unique_id
   and orders.purchase_at >= dims.valid_from
   and (dims.valid_to is null or orders.purchase_at < dims.valid_to)
