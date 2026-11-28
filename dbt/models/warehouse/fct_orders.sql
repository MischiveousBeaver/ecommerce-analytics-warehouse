-- depends_on: {{ ref('stg_orders__versions') }}
-- depends_on: {{ ref('stg_order_items') }}
-- depends_on: {{ ref('stg_order_payments') }}
-- depends_on: {{ ref('stg_order_reviews') }}
-- Accumulating snapshot: one row per order, updated in place as the order moves through its
-- milestones (purchase -> approval -> carrier -> delivery -> review).
--
-- Incremental: each run re-computes only the orders that changed since the last run, i.e. any
-- order with a new version, item, payment or review staged after the newest source_staged_at
-- already in this table. delete+insert on order_key then swaps the old row for the new one.
{{
    config(
        materialized='incremental',
        unique_key='order_key',
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns',
        indexes=[
            {'columns': ['order_key'], 'unique': True},
            {'columns': ['order_id'], 'unique': True},
            {'columns': ['purchase_date']},
        ]
    )
}}

with
{% if is_incremental() %}
watermark as (
    select coalesce(max(source_staged_at), '1900-01-01'::timestamptz) as staged_at from {{ this }}
),

changed_orders as (
    select order_id from {{ ref('stg_orders__versions') }} where staged_at > (select staged_at from watermark)
    union
    select order_id from {{ ref('stg_order_items') }} where staged_at > (select staged_at from watermark)
    union
    select order_id from {{ ref('stg_order_payments') }} where staged_at > (select staged_at from watermark)
    union
    select order_id from {{ ref('stg_order_reviews') }} where staged_at > (select staged_at from watermark)
),
{% endif %}

orders as (
    select *
    from {{ ref('stg_orders') }}
    {% if is_incremental() %}
    where order_id in (select order_id from changed_orders)
    {% endif %}
),

customer_versions as (
    -- point-in-time join: the customer version valid when the order was placed
    select orders.order_id, customers.customer_unique_id, dims.customer_sk, dims.latitude, dims.longitude
    from orders
    join {{ ref('stg_customers') }} as customers using (customer_id)
    join {{ ref('dim_customer') }} as dims
        on dims.customer_unique_id = customers.customer_unique_id
       and orders.purchase_at >= dims.valid_from
       and (dims.valid_to is null or orders.purchase_at < dims.valid_to)
),

joined as (
    select
        orders.*,
        customer_versions.customer_sk,
        customer_versions.customer_unique_id,
        items.item_count,
        items.seller_count,
        items.product_count,
        items.items_value,
        items.freight_value,
        items.primary_seller_id,
        items.primary_product_id,
        items.max_staged_at         as items_staged_at,
        payments.payment_value,
        payments.payment_count,
        payments.payment_types,
        payments.max_installments,
        payments.used_voucher,
        payments.max_staged_at      as payments_staged_at,
        reviews.review_score,
        reviews.review_count,
        reviews.max_staged_at       as reviews_staged_at,
        {{ haversine_km('customer_versions.latitude', 'customer_versions.longitude', 'sellers.latitude', 'sellers.longitude') }} as distance_km
    from orders
    left join customer_versions using (order_id)
    left join {{ ref('int_order_items_summary') }} as items using (order_id)
    left join {{ ref('int_order_payments_summary') }} as payments using (order_id)
    left join {{ ref('int_order_reviews_summary') }} as reviews using (order_id)
    left join {{ ref('dim_seller') }} as sellers on sellers.seller_id = items.primary_seller_id
)

select
    {{ surrogate_key(['order_id']) }}                       as order_key,
    order_id,
    customer_sk,
    customer_unique_id,
    {{ nullable_surrogate_key('primary_seller_id') }}       as primary_seller_key,
    {{ nullable_surrogate_key('primary_product_id') }}      as primary_product_key,
    order_status,
    order_status in ('canceled', 'unavailable')             as is_canceled,
    delivered_customer_at is not null
        and order_status = 'delivered'                      as is_delivered,

    -- milestones
    purchase_at,
    purchase_at::date                                       as purchase_date,
    approved_at,
    delivered_carrier_at,
    delivered_customer_at,
    estimated_delivery_date,

    -- lead times; NULL when a step is missing or recorded out of order
    case when approved_at >= purchase_at
         then round((extract(epoch from approved_at - purchase_at) / 3600.0)::numeric, 2) end      as hours_to_approve,
    case when delivered_carrier_at >= approved_at
         then round({{ days_between('approved_at', 'delivered_carrier_at') }}::numeric, 2) end     as days_approval_to_carrier,
    case when delivered_customer_at >= delivered_carrier_at
         then round({{ days_between('delivered_carrier_at', 'delivered_customer_at') }}::numeric, 2) end as days_in_transit,
    case when delivered_customer_at is not null
         then round({{ days_between('purchase_at', 'delivered_customer_at') }}::numeric, 2) end    as delivery_days,
    estimated_delivery_date - purchase_at::date                                                    as promised_days,
    -- positive = days late, negative = days early
    case when delivered_customer_at is not null
         then delivered_customer_at::date - estimated_delivery_date end                            as delay_days,
    case
        when delivered_customer_at is null then 'not_delivered'
        when delivered_customer_at::date > estimated_delivery_date then 'late'
        else 'on_time'
    end                                                     as delivery_status,

    -- contents and money
    coalesce(item_count, 0)                                 as item_count,
    coalesce(seller_count, 0)                               as seller_count,
    coalesce(product_count, 0)                              as product_count,
    coalesce(items_value, 0)                                as items_value,
    coalesce(freight_value, 0)                              as freight_value,
    coalesce(items_value, 0) + coalesce(freight_value, 0)   as order_value,
    coalesce(payment_value, 0)                              as payment_value,
    coalesce(payment_count, 0)                              as payment_count,
    payment_types,
    max_installments,
    coalesce(used_voucher, false)                           as used_voucher,
    abs(coalesce(payment_value, 0) - coalesce(items_value, 0) - coalesce(freight_value, 0))
        <= {{ var('payment_tolerance') }}                   as payment_matches_order,

    -- feedback and logistics
    review_score,
    coalesce(review_count, 0)                               as review_count,
    round(distance_km::numeric, 1)                          as distance_km,

    -- data quality flags (kept, not dropped: the order still happened)
    (delivered_carrier_at < approved_at
        or delivered_customer_at < delivered_carrier_at
        or (order_status = 'delivered' and delivered_customer_at is null)
        or (order_status <> 'delivered' and delivered_customer_at is not null)) is true as has_timestamp_anomaly,

    version_count,
    first_seen_date,
    last_changed_date,
    greatest(staged_at, items_staged_at, payments_staged_at, reviews_staged_at) as source_staged_at
from joined
