-- SCD2 check: each version ends exactly where the next one starts (no gaps, no overlaps).
select *
from (
    select
        customer_unique_id,
        version_number,
        valid_to,
        lead(valid_from) over (partition by customer_unique_id order by version_number) as next_valid_from
    from {{ ref('dim_customer') }}
) as versions
where valid_to is distinct from next_valid_from
