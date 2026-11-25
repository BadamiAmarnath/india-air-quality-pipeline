-- Fact table. Grain: one row per city per hour (IST).

with hourly as (

    select * from {{ ref('int_city_hourly') }}

)

select
    {{ dbt_utils.generate_surrogate_key(['city_id', 'hour_ts_ist']) }} as city_hour_key,
    city_id,
    date_ist as date_day,
    hour_ts_ist,
    hour_ts_utc,
    cast(extract(hour from hour_ts_ist) as integer) as hour_of_day,

    pm2_5_ugm3,
    pm10_ugm3,
    no2_ugm3,
    so2_ugm3,
    o3_ugm3,
    co_ugm3,
    us_aqi,
    european_aqi,

    temperature_c,
    relative_humidity_pct,
    precipitation_mm,
    rain_mm,
    wind_speed_kmh,
    wind_direction_deg,
    surface_pressure_hpa,
    cloud_cover_pct,

    pm2_5_ugm3 > {{ var('pm25_safe_limit_ugm3') }} as is_pm25_above_safe_limit,
    precipitation_mm > 0 as is_wet_hour,
    has_air_quality,
    has_weather
from hourly
