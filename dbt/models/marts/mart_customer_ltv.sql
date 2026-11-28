-- Head of Growth: what is a customer worth over their lifetime, and how long until they reorder?
-- LAG() gives each order the previous order's time, so the gap between purchases is one subtraction.
with orders as (
    select
        customer_unique_id,
        purchase_at,
        order_value,
        primary_product_key,
        lag(purchase_at) over (partition by customer_unique_id order by purchase_at)        as previous_purchase_at,
        row_number() over (partition by customer_unique_id order by purchase_at)            as order_number
    from {{ ref('fct_orders') }}
    where not is_canceled
      and purchase_date between '{{ var("analysis_start_date") }}' and '{{ var("analysis_end_date") }}'
),

first_category as (
    select orders.customer_unique_id, products.category_group as first_order_category_group
    from orders
    left join {{ ref('dim_product') }} as products on products.product_key = orders.primary_product_key
    where orders.order_number = 1
),

lifetimes as (
    select
        customer_unique_id,
        min(purchase_at)::date                          as first_order_date,
        max(purchase_at)::date                          as last_order_date,
        date_trunc('month', min(purchase_at))::date     as acquisition_month,
        count(*)                                        as orders,
        sum(order_value)                                as lifetime_value,
        round(avg(order_value), 2)                      as avg_order_value,
        max(purchase_at)::date - min(purchase_at)::date as lifespan_days,
        round(avg({{ days_between('previous_purchase_at', 'purchase_at') }})
              filter (where previous_purchase_at is not null)::numeric, 1) as avg_days_between_orders
    from orders
    group by customer_unique_id
)

select
    lifetimes.*,
    lifetimes.orders > 1 as is_repeat_customer,
    first_category.first_order_category_group,
    current_address.state,
    current_address.region
from lifetimes
left join first_category using (customer_unique_id)
left join {{ ref('dim_customer') }} as current_address
    on current_address.customer_unique_id = lifetimes.customer_unique_id
   and current_address.is_current
