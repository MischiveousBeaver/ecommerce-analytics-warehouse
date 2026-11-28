-- Each order with the address its customer gave for it: the input of the SCD2 customer dimension.
select
    customers.customer_unique_id,
    customers.customer_id,
    customers.zip_code_prefix,
    customers.city,
    customers.state,
    orders.order_id,
    orders.purchase_at
from {{ ref('stg_customers') }} as customers
join {{ ref('stg_orders') }} as orders using (customer_id)
