-- One point per zip prefix. The source repeats each prefix hundreds of times with slightly
-- different coordinates and city spellings: average the distinct points and keep the most
-- common city and state. Points outside Brazil never reach staging (quarantined in Python).
with points as (
    select
        geolocation_zip_code_prefix             as zip_code_prefix,
        geolocation_lat                         as latitude,
        geolocation_lng                         as longitude,
        {{ normalize_text('geolocation_city') }} as city,
        geolocation_state                       as state
    from {{ source('olist', 'geolocation') }}
),

centroids as (
    select zip_code_prefix, avg(latitude) as latitude, avg(longitude) as longitude, count(*) as distinct_points
    from points
    group by zip_code_prefix
),

city_votes as (
    select
        zip_code_prefix, city, state,
        row_number() over (partition by zip_code_prefix order by count(*) desc, city, state) as vote_rank
    from points
    group by zip_code_prefix, city, state
)

select c.zip_code_prefix, c.latitude, c.longitude, v.city, v.state, c.distinct_points
from centroids as c
join city_votes as v
    on v.zip_code_prefix = c.zip_code_prefix
   and v.vote_rank = 1
