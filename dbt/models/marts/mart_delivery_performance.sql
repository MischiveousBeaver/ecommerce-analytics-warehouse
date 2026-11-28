-- Head of Operations: where and why are deliveries late?
-- One row per month and route (seller state -> customer state), delivered orders only.
-- PERCENTILE_CONT gives the median and the 90th percentile: averages hide the long tail that
-- customers actually complain about.
select
    date_trunc('month', orders.purchase_date)::date                 as order_month,
    sellers.state                                                   as seller_state,
    customers.state                                                 as customer_state,
    customers.region                                                as customer_region,
    sellers.state = customers.state                                 as is_same_state,
    count(*)                                                        as delivered_orders,
    round(avg((orders.delivery_status = 'on_time')::int), 4)        as on_time_rate,
    round(percentile_cont(0.5) within group (order by orders.delivery_days)::numeric, 1) as median_delivery_days,
    round(percentile_cont(0.9) within group (order by orders.delivery_days)::numeric, 1) as p90_delivery_days,
    round(avg(orders.promised_days), 1)                             as avg_promised_days,
    round(avg(orders.delay_days) filter (where orders.delivery_status = 'late'), 1) as avg_days_late_when_late,
    round(avg(orders.distance_km), 0)                               as avg_distance_km,
    round(avg(orders.freight_value), 2)                             as avg_freight_value
from {{ ref('fct_orders') }} as orders
join {{ ref('dim_seller') }} as sellers on sellers.seller_key = orders.primary_seller_key
join {{ ref('dim_customer') }} as customers on customers.customer_sk = orders.customer_sk
where orders.is_delivered
  and orders.purchase_date between '{{ var("analysis_start_date") }}' and '{{ var("analysis_end_date") }}'
group by 1, 2, 3, 4, 5
