-- City dimension: one row per city.

select
    city_id,
    city_name,
    state,
    region,
    latitude,
    longitude,
    is_coastal
from {{ ref('stg_cities') }}
