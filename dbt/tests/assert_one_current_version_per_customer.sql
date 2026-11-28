-- SCD2 check: every customer has exactly one current version.
select customer_unique_id, count(*) filter (where is_current) as current_versions
from {{ ref('dim_customer') }}
group by customer_unique_id
having count(*) filter (where is_current) <> 1
