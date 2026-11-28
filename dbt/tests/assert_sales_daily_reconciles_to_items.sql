-- The daily totals in the mart must equal the item fact they are built from, to the cent.
with mart as (
    select sum(gmv) as gmv, sum(orders) as orders
    from {{ ref('mart_sales_daily') }}
    where grouping_level = 'day'
),

facts as (
    select sum(items.price) as gmv, count(distinct items.order_id) as orders
    from {{ ref('fct_order_items') }} as items
    join {{ ref('fct_orders') }} as orders using (order_id)
    where not orders.is_canceled
      and items.purchase_date between '{{ var("analysis_start_date") }}' and '{{ var("analysis_end_date") }}'
)

select mart.gmv as mart_gmv, facts.gmv as fact_gmv, mart.orders as mart_orders, facts.orders as fact_orders
from mart cross join facts
where mart.gmv <> facts.gmv or mart.orders <> facts.orders
