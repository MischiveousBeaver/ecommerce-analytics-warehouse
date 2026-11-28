-- Head of Merchandising: what is bought together?
-- Market basket analysis at category level. For each pair of categories found in the same order:
--   support    = share of all orders containing both
--   confidence = share of orders with A that also contain B (and B -> A)
--   lift       = how much more often they co-occur than if they were independent (> 1 = affinity)
with order_categories as (
    select distinct items.order_id, products.category_name_en as category
    from {{ ref('fct_order_items') }} as items
    join {{ ref('fct_orders') }} as orders using (order_id)
    join {{ ref('dim_product') }} as products on products.product_key = items.product_key
    where not orders.is_canceled
      and products.category_name_en <> 'unknown'
      and items.purchase_date between '{{ var("analysis_start_date") }}' and '{{ var("analysis_end_date") }}'
),

total as (
    select count(distinct order_id) as orders from order_categories
),

category_orders as (
    select category, count(*) as orders from order_categories group by category
),

pairs as (
    select a.category as category_a, b.category as category_b, count(*) as pair_orders
    from order_categories as a
    join order_categories as b
        on a.order_id = b.order_id
       and a.category < b.category
    group by 1, 2
)

select
    pairs.category_a,
    pairs.category_b,
    pairs.pair_orders,
    category_a_orders.orders                                                         as category_a_orders,
    category_b_orders.orders                                                         as category_b_orders,
    round(pairs.pair_orders::numeric / total.orders, 6)                              as support,
    round(pairs.pair_orders::numeric / category_a_orders.orders, 4)                  as confidence_a_to_b,
    round(pairs.pair_orders::numeric / category_b_orders.orders, 4)                  as confidence_b_to_a,
    round(pairs.pair_orders::numeric * total.orders
          / (category_a_orders.orders * category_b_orders.orders), 2)                as lift
from pairs
cross join total
join category_orders as category_a_orders on category_a_orders.category = pairs.category_a
join category_orders as category_b_orders on category_b_orders.category = pairs.category_b
