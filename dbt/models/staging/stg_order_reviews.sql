-- review_creation_date is when Olist SENT the survey; the answer timestamp is when the
-- customer scored the order.
select
    review_id,
    order_id,
    review_score,
    nullif(trim(review_comment_title), '')      as comment_title,
    nullif(trim(review_comment_message), '')    as comment_message,
    review_creation_date                        as survey_sent_at,
    review_answer_timestamp                     as answered_at,
    staged_at
from {{ source('olist', 'order_reviews') }}
