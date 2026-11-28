-- One row per payment in an order (an order can mix vouchers and cards).
select
    {{ surrogate_key(['payments.order_id', 'payments.payment_sequential']) }} as payment_key,
    payments.order_id,
    payments.payment_sequential,
    payments.payment_type,
    payments.installments,
    case
        when payments.installments <= 1 then '1x'
        when payments.installments <= 3 then '2-3x'
        when payments.installments <= 6 then '4-6x'
        when payments.installments <= 10 then '7-10x'
        else '11x+'
    end                                 as installment_band,
    payments.payment_value,
    orders.purchase_at::date            as purchase_date
from {{ ref('stg_order_payments') }} as payments
join {{ ref('stg_orders') }} as orders using (order_id)
