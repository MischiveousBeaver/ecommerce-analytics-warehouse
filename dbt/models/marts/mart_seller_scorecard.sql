-- Head of Marketplace: which sellers carry the platform, and which hurt it?
-- One row per seller per month with GMV, cancellations, lateness and rating, the month's rank,
-- and an all-time Pareto class: A = sellers making up the first 80% of GMV, B = the next 15%,
-- C = the long tail. A multi-seller order counts for every seller in it.
with seller_orders as (
    select
        items.seller_key,
        items.order_id,
        date_trunc('month', items.purchase_date)::date  as order_month,
        sum(items.price)                                as gmv,
        count(*)                                        as items
    from {{ ref('fct_order_items') }} as items
    where items.purchase_date between '{{ var("analysis_start_date") }}' and '{{ var("analysis_end_date") }}'
    group by 1, 2, 3
),

monthly as (
    select
        seller_orders.seller_key,
        seller_orders.order_month,
        count(*)                                                                as orders,
        count(*) filter (where orders.is_canceled)                              as canceled_orders,
        coalesce(sum(seller_orders.gmv) filter (where not orders.is_canceled), 0)   as gmv,
        coalesce(sum(seller_orders.items) filter (where not orders.is_canceled), 0) as items,
        count(*) filter (where orders.delivery_status = 'late')                 as late_orders,
        count(*) filter (where orders.delivery_status in ('late', 'on_time'))   as delivered_orders,
        avg(orders.review_score)                                                as avg_review_score
    from seller_orders
    join {{ ref('fct_orders') }} as orders using (order_id)
    group by 1, 2
),

alltime as (
    select seller_key, sum(gmv) as alltime_gmv
    from monthly
    group by seller_key
),

pareto as (
    select
        seller_key,
        alltime_gmv,
        rank() over (order by alltime_gmv desc)                                 as alltime_rank,
        coalesce(sum(alltime_gmv) over (
            order by alltime_gmv desc, seller_key rows between unbounded preceding and 1 preceding
        ), 0) / nullif(sum(alltime_gmv) over (), 0)                             as gmv_share_before
    from alltime
)

select
    sellers.seller_id,
    sellers.state                                                               as seller_state,
    monthly.order_month,
    monthly.orders,
    monthly.canceled_orders,
    monthly.gmv,
    monthly.items,
    round(monthly.canceled_orders::numeric / monthly.orders, 4)                 as cancel_rate,
    round(monthly.late_orders::numeric / nullif(monthly.delivered_orders, 0), 4) as late_rate,
    round(monthly.avg_review_score, 2)                                          as avg_review_score,
    rank() over (partition by monthly.order_month order by monthly.gmv desc)    as gmv_rank_in_month,
    sum(monthly.gmv) over (partition by monthly.seller_key order by monthly.order_month) as cumulative_gmv,
    pareto.alltime_gmv,
    pareto.alltime_rank,
    case
        when pareto.gmv_share_before < 0.80 then 'A'
        when pareto.gmv_share_before < 0.95 then 'B'
        else 'C'
    end                                                                         as pareto_class
from monthly
join pareto using (seller_key)
join {{ ref('dim_seller') }} as sellers using (seller_key)
