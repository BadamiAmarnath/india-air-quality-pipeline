-- One row per city per hour of weather data.

with source as (

    select * from {{ source('raw', 'weather_hourly') }}

),

latest_load as (

    select *
    from source
    qualify row_number() over (partition by city_id, data_date order by loaded_at desc) = 1

),

flattened as (

    {{ flatten_hourly('latest_load', [
        'temperature_2m', 'relative_humidity_2m', 'precipitation', 'rain',
        'wind_speed_10m', 'wind_direction_10m', 'surface_pressure', 'cloud_cover'
    ]) }}

)

select
    city_id,
    hour_ts_ist,
    {{ dbt.dateadd('second', '-1 * utc_offset_seconds', 'hour_ts_ist') }} as hour_ts_utc,
    cast(hour_ts_ist as date) as date_ist,
    temperature_2m as temperature_c,
    relative_humidity_2m as relative_humidity_pct,
    precipitation as precipitation_mm,
    rain as rain_mm,
    wind_speed_10m as wind_speed_kmh,
    wind_direction_10m as wind_direction_deg,
    surface_pressure as surface_pressure_hpa,
    cloud_cover as cloud_cover_pct,
    loaded_at
from flattened
