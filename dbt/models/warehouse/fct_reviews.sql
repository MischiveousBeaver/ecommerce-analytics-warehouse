-- One row per review. Olist sends the survey around delivery; the score exists once answered.
with shared as (
    select review_id, count(*) > 1 as covers_several_orders
    from {{ ref('stg_order_reviews') }}
    group by review_id
)

select
    {{ surrogate_key(['reviews.review_id', 'reviews.order_id']) }} as review_key,
    reviews.review_id,
    reviews.order_id,
    reviews.review_score,
    reviews.review_score <= 2                                   as is_negative,
    reviews.review_score >= 4                                   as is_positive,
    reviews.comment_title is not null                           as has_title,
    reviews.comment_message is not null                         as has_comment,
    coalesce(length(reviews.comment_message), 0)                as comment_length,
    reviews.survey_sent_at,
    reviews.answered_at,
    round((extract(epoch from reviews.answered_at - reviews.survey_sent_at) / 3600.0)::numeric, 1) as hours_to_answer,
    orders.purchase_at::date                                    as purchase_date,
    orders.delivered_customer_at,
    reviews.survey_sent_at::date < orders.purchase_at::date     as is_sent_before_purchase,
    shared.covers_several_orders
from {{ ref('stg_order_reviews') }} as reviews
join {{ ref('stg_orders') }} as orders using (order_id)
join shared using (review_id)
