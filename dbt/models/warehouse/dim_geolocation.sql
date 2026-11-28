-- One row per zip prefix with its centroid and region.
select
    geo.zip_code_prefix,
    geo.latitude,
    geo.longitude,
    geo.city,
    geo.state,
    states.state_name,
    states.region,
    geo.distinct_points
from {{ ref('stg_geolocation') }} as geo
left join {{ ref('brazil_states') }} as states using (state)
