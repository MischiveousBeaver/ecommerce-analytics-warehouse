-- Head of Merchandising: which categories grow, which shrink?
-- The category x month grid is densified first (a month with no sales is a 0, not a missing
-- row), otherwise LAG() would compare a month with whatever month happened to come before it.
with monthly as (
    select
        products.category_name_en                       as category,
        products.category_group,
        date_trunc('month', items.purchase_date)::date  as order_month,
        count(distinct items.order_id)                  as orders,
        count(*)                                        as items,
        sum(items.price)                                as gmv
    from {{ ref('fct_order_items') }} as items
    join {{ ref('fct_orders') }} as orders using (order_id)
    join {{ ref('dim_product') }} as products on products.product_key = items.product_key
    where not orders.is_canceled
      and items.purchase_date between '{{ var("analysis_start_date") }}' and '{{ var("analysis_end_date") }}'
    group by 1, 2, 3
),

months as (
    select generate_series(
        '{{ var("analysis_start_date") }}'::date,
        date_trunc('month', '{{ var("analysis_end_date") }}'::date)::date,
        interval '1 month'
    )::date as order_month
),

grid as (
    select categories.category, categories.category_group, months.order_month
    from (select distinct category, category_group from monthly) as categories
    cross join months
),

filled as (
    select
        grid.*,
        coalesce(monthly.orders, 0) as orders,
        coalesce(monthly.items, 0)  as items,
        coalesce(monthly.gmv, 0)    as gmv
    from grid
    left join monthly using (category, category_group, order_month)
)

select
    category,
    category_group,
    order_month,
    orders,
    items,
    gmv,
    round(gmv / nullif(items, 0), 2)                                            as avg_item_price,
    round(gmv / nullif(sum(gmv) over (partition by order_month), 0), 4)          as share_of_month_gmv,
    round(gmv / nullif(lag(gmv) over by_month, 0) - 1, 4)                        as mom_growth,
    round(gmv / nullif(lag(gmv, 12) over by_month, 0) - 1, 4)                    as yoy_growth,
    rank() over (partition by order_month order by gmv desc)                     as rank_in_month
from filled
window by_month as (partition by category order by order_month)
