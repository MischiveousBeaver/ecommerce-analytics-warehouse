-- Head of Customer Experience: what drives 1 and 2-star reviews?
-- Long format: one row per driver and bucket, so one dashboard visual per driver needs no
-- reshaping. Each order's review is counted once per driver.
with reviewed as (
    select
        reviews.review_score,
        orders.delivery_status,
        orders.delay_days,
        orders.delivery_days,
        orders.item_count,
        orders.seller_count,
        case when orders.items_value > 0 then orders.freight_value / orders.items_value end as freight_ratio,
        coalesce(products.category_group, 'Unknown') as category_group
    from {{ ref('fct_reviews') }} as reviews
    join {{ ref('fct_orders') }} as orders using (order_id)
    left join {{ ref('dim_product') }} as products on products.product_key = orders.primary_product_key
    where orders.purchase_date between '{{ var("analysis_start_date") }}' and '{{ var("analysis_end_date") }}'
),

bucketed as (
    select 'delivery_delay' as driver, review_score,
        case
            when delivery_status = 'not_delivered' then 7
            when delay_days <= -8 then 1
            when delay_days <= -1 then 2
            when delay_days = 0 then 3
            when delay_days <= 3 then 4
            when delay_days <= 7 then 5
            else 6
        end as bucket_order
    from reviewed

    union all
    select 'delivery_time', review_score,
        case
            when delivery_days < 7 then 1
            when delivery_days < 14 then 2
            when delivery_days < 21 then 3
            when delivery_days < 30 then 4
            else 5
        end
    from reviewed
    where delivery_days is not null

    union all
    select 'freight_ratio', review_score,
        case
            when freight_ratio < 0.10 then 1
            when freight_ratio < 0.20 then 2
            when freight_ratio < 0.35 then 3
            when freight_ratio < 0.50 then 4
            else 5
        end
    from reviewed
    where freight_ratio is not null

    union all
    select 'items_per_order', review_score, least(item_count, 3)
    from reviewed
    where item_count > 0

    union all
    select 'sellers_per_order', review_score, least(seller_count, 2)
    from reviewed
    where seller_count > 0
),

labels (driver, bucket_order, bucket) as (
    values
        ('delivery_delay', 1, '8+ days early'), ('delivery_delay', 2, '1-7 days early'),
        ('delivery_delay', 3, 'on the estimated day'), ('delivery_delay', 4, '1-3 days late'),
        ('delivery_delay', 5, '4-7 days late'), ('delivery_delay', 6, '8+ days late'),
        ('delivery_delay', 7, 'not delivered'),
        ('delivery_time', 1, 'under 7 days'), ('delivery_time', 2, '7-13 days'), ('delivery_time', 3, '14-20 days'),
        ('delivery_time', 4, '21-29 days'), ('delivery_time', 5, '30+ days'),
        ('freight_ratio', 1, 'freight under 10% of price'), ('freight_ratio', 2, '10-20%'),
        ('freight_ratio', 3, '20-35%'), ('freight_ratio', 4, '35-50%'), ('freight_ratio', 5, '50%+'),
        ('items_per_order', 1, '1 item'), ('items_per_order', 2, '2 items'), ('items_per_order', 3, '3+ items'),
        ('sellers_per_order', 1, '1 seller'), ('sellers_per_order', 2, '2+ sellers')
),

by_bucket as (
    select labels.driver, labels.bucket_order, labels.bucket, bucketed.review_score
    from bucketed
    join labels using (driver, bucket_order)

    union all
    select 'category_group', 0, category_group, review_score
    from reviewed
)

select
    driver,
    bucket_order,
    bucket,
    count(*)                                                                    as reviews,
    round(avg(review_score), 2)                                                 as avg_review_score,
    round(count(*) filter (where review_score <= 2)::numeric / count(*), 4)     as negative_share,
    round(count(*) filter (where review_score >= 4)::numeric / count(*), 4)     as positive_share,
    round(count(*)::numeric / sum(count(*)) over (partition by driver), 4)      as share_of_reviews
from by_bucket
group by driver, bucket_order, bucket
