-- Head of Growth: of the customers who first bought in a month, how many came back later?
-- One row per acquisition cohort per month since first purchase. generate_series fills the
-- months in which nobody came back, so every cohort has a complete, gap-free curve.
with params as (
    select date_trunc('month', '{{ var("analysis_end_date") }}'::date)::date as last_month
),

orders as (
    select customer_unique_id, date_trunc('month', purchase_at)::date as order_month, order_value
    from {{ ref('fct_orders') }}
    where not is_canceled
      and purchase_date between '{{ var("analysis_start_date") }}' and '{{ var("analysis_end_date") }}'
),

first_orders as (
    select customer_unique_id, min(order_month) as cohort_month
    from orders
    group by customer_unique_id
),

cohort_sizes as (
    select cohort_month, count(*) as cohort_size
    from first_orders
    group by cohort_month
),

activity as (
    select
        first_orders.cohort_month,
        {{ months_between('first_orders.cohort_month', 'orders.order_month') }} as months_since_first,
        count(distinct orders.customer_unique_id)   as active_customers,
        count(*)                                    as orders,
        sum(orders.order_value)                     as revenue
    from orders
    join first_orders using (customer_unique_id)
    group by 1, 2
),

grid as (
    select cohort_sizes.cohort_month, cohort_sizes.cohort_size, months.months_since_first
    from cohort_sizes
    cross join params
    cross join lateral generate_series(0, {{ months_between('cohort_sizes.cohort_month', 'params.last_month') }})
        as months(months_since_first)
)

select
    grid.cohort_month,
    grid.months_since_first,
    (grid.cohort_month + make_interval(months => grid.months_since_first))::date   as activity_month,
    grid.cohort_size,
    coalesce(activity.active_customers, 0)                                          as active_customers,
    round(coalesce(activity.active_customers, 0)::numeric / grid.cohort_size, 4)    as retention_rate,
    coalesce(activity.orders, 0)                                                    as orders,
    coalesce(activity.revenue, 0)                                                   as revenue,
    round(sum(coalesce(activity.revenue, 0)) over (
        partition by grid.cohort_month order by grid.months_since_first
    ) / grid.cohort_size, 2)                                                        as cumulative_revenue_per_customer
from grid
left join activity using (cohort_month, months_since_first)
