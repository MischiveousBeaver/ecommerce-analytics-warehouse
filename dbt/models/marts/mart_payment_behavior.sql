-- CFO: how do customers pay, and how far do they stretch payments?
-- Window functions give each row its share of all payment value and of its payment type.
with payments as (
    select payments.payment_type, payments.installment_band, payments.order_id, payments.payment_value
    from {{ ref('fct_payments') }} as payments
    join {{ ref('fct_orders') }} as orders using (order_id)
    where not orders.is_canceled
      and payments.purchase_date between '{{ var("analysis_start_date") }}' and '{{ var("analysis_end_date") }}'
)

select
    payment_type,
    installment_band,
    count(*)                                                                        as payments,
    count(distinct order_id)                                                        as orders,
    sum(payment_value)                                                              as total_value,
    round(avg(payment_value), 2)                                                    as avg_payment_value,
    round(sum(payment_value) / sum(sum(payment_value)) over (), 4)                  as share_of_value,
    round(count(*)::numeric / sum(count(*)) over (partition by payment_type), 4)    as share_within_type
from payments
group by payment_type, installment_band
