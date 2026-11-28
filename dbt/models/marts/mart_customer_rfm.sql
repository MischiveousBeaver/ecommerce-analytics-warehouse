-- Head of Growth: which customers are worth what, and who should marketing target?
-- Recency and Monetary are scored in quintiles with NTILE(5). Frequency is NOT: about 97% of
-- Olist customers buy once, so quintiles would split identical customers at random. It is
-- bucketed instead: 1 order = 1, 2 orders = 3, 3+ orders = 5.
with customers as (
    select
        customer_unique_id,
        min(purchase_date)  as first_order_date,
        max(purchase_date)  as last_order_date,
        count(*)            as frequency,
        sum(order_value)    as monetary
    from {{ ref('fct_orders') }}
    where not is_canceled
      and purchase_date between '{{ var("analysis_start_date") }}' and '{{ var("analysis_end_date") }}'
    group by customer_unique_id
),

scored as (
    select
        *,
        '{{ var("rfm_reference_date") }}'::date - last_order_date             as recency_days,
        ntile(5) over (order by last_order_date, customer_unique_id)            as r_score,
        case when frequency >= 3 then 5 when frequency = 2 then 3 else 1 end   as f_score,
        ntile(5) over (order by monetary, customer_unique_id)                   as m_score
    from customers
)

select
    scored.customer_unique_id,
    current_address.state,
    current_address.region,
    scored.first_order_date,
    scored.last_order_date,
    scored.recency_days,
    scored.frequency,
    scored.monetary,
    scored.r_score,
    scored.f_score,
    scored.m_score,
    concat(scored.r_score, scored.f_score, scored.m_score) as rfm_code,
    case
        when scored.frequency >= 2 and scored.r_score >= 4 and scored.m_score >= 4 then 'Champions'
        when scored.frequency >= 2 then 'Loyal'
        when scored.m_score = 5 and scored.r_score >= 3 then 'Big spenders'
        when scored.r_score >= 4 then 'Promising'
        when scored.r_score = 3 then 'Needs attention'
        when scored.m_score >= 3 then 'At risk'
        else 'Hibernating'
    end as segment
from scored
left join {{ ref('dim_customer') }} as current_address
    on current_address.customer_unique_id = scored.customer_unique_id
   and current_address.is_current
