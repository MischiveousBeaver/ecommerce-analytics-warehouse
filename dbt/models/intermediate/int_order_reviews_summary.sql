-- One row per order: its review score (averaged in the rare case of several reviews).
select
    order_id,
    avg(review_score)::numeric(3, 2)    as review_score,
    count(*)                            as review_count,
    min(answered_at)                    as first_answered_at,
    max(staged_at)                      as max_staged_at
from {{ ref('stg_order_reviews') }}
group by order_id
