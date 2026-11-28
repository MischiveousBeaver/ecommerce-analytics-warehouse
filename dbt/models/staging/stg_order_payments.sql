select
    order_id,
    payment_sequential,
    payment_type,
    payment_installments as installments,
    payment_value,
    staged_at
from {{ source('olist', 'order_payments') }}
