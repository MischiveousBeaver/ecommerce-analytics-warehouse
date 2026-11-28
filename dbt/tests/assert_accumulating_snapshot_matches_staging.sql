-- The incremental accumulating snapshot must equal a fresh read of staging: same orders, same
-- status and milestones, and the items, payments and review that arrived on later days.
-- Any row returned is an order an incremental run failed to update.
with fresh as (
    select
        latest.order_id,
        latest.order_status,
        latest.approved_at,
        latest.delivered_carrier_at,
        latest.delivered_customer_at,
        coalesce(items.item_count, 0)       as item_count,
        coalesce(payments.payment_value, 0) as payment_value,
        reviews.review_score
    from {{ ref('stg_orders') }} as latest
    left join {{ ref('int_order_items_summary') }} as items using (order_id)
    left join {{ ref('int_order_payments_summary') }} as payments using (order_id)
    left join {{ ref('int_order_reviews_summary') }} as reviews using (order_id)
)

select coalesce(facts.order_id, fresh.order_id) as order_id, facts.order_status, fresh.order_status as staged_status
from {{ ref('fct_orders') }} as facts
full outer join fresh using (order_id)
where facts.order_id is null
   or fresh.order_id is null
   or facts.order_status <> fresh.order_status
   or facts.approved_at is distinct from fresh.approved_at
   or facts.delivered_carrier_at is distinct from fresh.delivered_carrier_at
   or facts.delivered_customer_at is distinct from fresh.delivered_customer_at
   or facts.item_count <> fresh.item_count
   or facts.payment_value <> fresh.payment_value
   or facts.review_score is distinct from fresh.review_score
