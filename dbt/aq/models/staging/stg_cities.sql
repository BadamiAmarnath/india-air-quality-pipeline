-- The 20 cities the pipeline collects, as loaded from ingestion/cities.csv.

select
    city_id,
    city_name,
    state,
    region,
    latitude,
    longitude,
    is_coastal
from {{ source('raw', 'cities') }}
