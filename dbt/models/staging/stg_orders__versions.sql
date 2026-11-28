-- Every version of every order: the history the accumulating snapshot is built from.
select
    order_id,
    effective_date,
    customer_id,
    order_status,
    order_purchase_timestamp        as purchase_at,
    order_approved_at               as approved_at,
    order_delivered_carrier_date    as delivered_carrier_at,
    order_delivered_customer_date   as delivered_customer_at,
    order_estimated_delivery_date   as estimated_delivery_date,
    run_id,
    staged_at
from {{ source('olist', 'orders') }}
