-- One row per order: how it was paid.
select
    order_id,
    sum(payment_value)                                      as payment_value,
    count(*)                                                as payment_count,
    string_agg(distinct payment_type, ', ' order by payment_type) as payment_types,
    max(installments)                                       as max_installments,
    bool_or(payment_type = 'voucher')                       as used_voucher,
    max(staged_at)                                          as max_staged_at
from {{ ref('stg_order_payments') }}
group by order_id
