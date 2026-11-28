-- SCD Type 2 on the real customer (customer_unique_id).
--
-- Olist issues a new customer_id for every order, each with the address given for that order.
-- Ordered by purchase time, consecutive orders with the same address form one version; a new
-- address starts the next one. valid_from is the first order at that address, valid_to the next
-- version's valid_from (NULL while current).
--
-- Why not a dbt snapshot: a snapshot only records state at the moments it runs, so loading two
-- years of history in one backfill run would keep only the latest address. Staging already holds
-- every order with its address, so the full history is rebuilt from it on every run instead.
-- version_number never changes once assigned (history only grows), so customer_sk is stable
-- and facts written earlier keep pointing at the right version.
with customer_orders as (
    select * from {{ ref('int_customer_orders') }}
),

changes as (
    select
        *,
        case
            when (zip_code_prefix, city, state)
                 is distinct from (lag(zip_code_prefix) over by_purchase, lag(city) over by_purchase, lag(state) over by_purchase)
            then 1 else 0
        end as starts_version
    from customer_orders
    window by_purchase as (partition by customer_unique_id order by purchase_at, customer_id)
),

numbered as (
    select
        *,
        sum(starts_version) over (
            partition by customer_unique_id order by purchase_at, customer_id
            rows between unbounded preceding and current row
        ) as version_number
    from changes
),

versions as (
    select
        customer_unique_id,
        version_number,
        min(zip_code_prefix)    as zip_code_prefix,     -- constant within a version
        min(city)               as city,
        min(state)              as state,
        min(purchase_at)        as valid_from,
        count(*)                as orders_in_version
    from numbered
    group by customer_unique_id, version_number
)

select
    {{ surrogate_key(['versions.customer_unique_id', 'versions.version_number']) }} as customer_sk,
    versions.customer_unique_id,
    versions.version_number,
    versions.zip_code_prefix,
    versions.city,
    versions.state,
    states.state_name,
    states.region,
    geo.latitude,
    geo.longitude,
    versions.valid_from,
    lead(versions.valid_from) over by_version           as valid_to,
    lead(versions.valid_from) over by_version is null   as is_current,
    versions.orders_in_version,
    count(*) over (partition by versions.customer_unique_id) as version_count
from versions
left join {{ ref('brazil_states') }} as states on states.state = versions.state
left join {{ ref('stg_geolocation') }} as geo on geo.zip_code_prefix = versions.zip_code_prefix
window by_version as (partition by versions.customer_unique_id order by versions.version_number)
