-- Shares of payment value across all rows must add up to 100% (within rounding).
select sum(share_of_value) as total_share
from {{ ref('mart_payment_behavior') }}
having abs(sum(share_of_value) - 1) > 0.001
