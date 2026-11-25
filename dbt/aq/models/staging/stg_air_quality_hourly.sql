-- One row per city per hour of air-quality data.
-- Flattens the raw API arrays, names the pollutants clearly and adds the UTC time.

with source as (

    select * from {{ source('raw', 'air_quality_hourly') }}

),

latest_load as (

    -- Loads replace whole dates, so there should be one row per city and day.
    -- Keeping only the newest copy makes this model safe even if that ever breaks.
    select *
    from source
    qualify row_number() over (partition by city_id, data_date order by loaded_at desc) = 1

),

flattened as (

    {{ flatten_hourly('latest_load', [
        'pm2_5', 'pm10', 'nitrogen_dioxide', 'sulphur_dioxide',
        'ozone', 'carbon_monoxide', 'us_aqi', 'european_aqi'
    ]) }}

)

select
    city_id,
    hour_ts_ist,
    {{ dbt.dateadd('second', '-1 * utc_offset_seconds', 'hour_ts_ist') }} as hour_ts_utc,
    cast(hour_ts_ist as date) as date_ist,
    pm2_5 as pm2_5_ugm3,
    pm10 as pm10_ugm3,
    nitrogen_dioxide as no2_ugm3,
    sulphur_dioxide as so2_ugm3,
    ozone as o3_ugm3,
    carbon_monoxide as co_ugm3,
    cast(round(us_aqi) as integer) as us_aqi,
    cast(round(european_aqi) as integer) as european_aqi,
    loaded_at
from flattened
