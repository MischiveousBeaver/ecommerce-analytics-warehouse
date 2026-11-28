-- CFO: how are GMV, orders and freight trending, by state and category group?
-- GROUPING SETS computes every subtotal in one pass: day x state x category, day x state,
-- day x category and the day total. grouping_level says which row is which.
-- GMV = item prices of orders that were not canceled or unavailable.
with items as (
    select
        items.purchase_date     as order_date,
        customers.state         as customer_state,
        products.category_group,
        items.order_id,
        items.price,
        items.freight_value
    from {{ ref('fct_order_items') }} as items
    join {{ ref('fct_orders') }} as orders using (order_id)
    join {{ ref('dim_customer') }} as customers on customers.customer_sk = items.customer_sk
    join {{ ref('dim_product') }} as products on products.product_key = items.product_key
    where not orders.is_canceled
      and items.purchase_date between '{{ var("analysis_start_date") }}' and '{{ var("analysis_end_date") }}'
)

select
    order_date,
    case when grouping(customer_state) = 1 then 'All states' else customer_state end         as customer_state,
    case when grouping(category_group) = 1 then 'All categories' else category_group end     as category_group,
    case grouping(customer_state, category_group)
        when 0 then 'state x category'
        when 1 then 'state'
        when 2 then 'category'
        else 'day'
    end                                                         as grouping_level,
    count(distinct order_id)                                    as orders,
    count(*)                                                    as items,
    sum(price)                                                  as gmv,
    sum(freight_value)                                          as freight,
    sum(price + freight_value)                                  as revenue_incl_freight,
    round(sum(price) / nullif(count(distinct order_id), 0), 2) as avg_order_value,
    round(sum(freight_value) / nullif(sum(price + freight_value), 0), 4) as freight_share
from items
group by grouping sets (
    (order_date, customer_state, category_group),
    (order_date, customer_state),
    (order_date, category_group),
    (order_date)
)
