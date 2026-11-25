-- Daily summary. Grain: one row per city per day (IST).
-- Adds the Indian (CPCB) PM2.5 AQI category from the 24-hour average, using the
-- cpcb_pm25_bands seed. Open-Meteo only gives US and European AQI.

with hourly as (

    select * from {{ ref('fct_city_hourly') }}

),

bands as (

    select * from {{ ref('cpcb_pm25_bands') }}

),

daily as (

    select
        city_id,
        date_day,
        count(*) as hours_recorded,
        count(pm2_5_ugm3) as hours_with_pm25,
        avg(pm2_5_ugm3) as avg_pm2_5_ugm3,
        max(pm2_5_ugm3) as max_pm2_5_ugm3,
        min(pm2_5_ugm3) as min_pm2_5_ugm3,
        avg(pm10_ugm3) as avg_pm10_ugm3,
        avg(no2_ugm3) as avg_no2_ugm3,
        avg(so2_ugm3) as avg_so2_ugm3,
        avg(o3_ugm3) as avg_o3_ugm3,
        avg(co_ugm3) as avg_co_ugm3,
        max(us_aqi) as max_us_aqi,
        sum(case when is_pm25_above_safe_limit then 1 else 0 end) as hours_above_safe_limit,
        sum(precipitation_mm) as total_precipitation_mm,
        avg(wind_speed_kmh) as avg_wind_speed_kmh,
        max(wind_speed_kmh) as max_wind_speed_kmh,
        avg(temperature_c) as avg_temperature_c,
        min(temperature_c) as min_temperature_c,
        max(temperature_c) as max_temperature_c,
        avg(relative_humidity_pct) as avg_relative_humidity_pct
    from hourly
    group by city_id, date_day

)

select
    {{ dbt_utils.generate_surrogate_key(['daily.city_id', 'daily.date_day']) }} as city_day_key,
    daily.*,
    daily.hours_recorded = 24 and daily.hours_with_pm25 = 24 as is_complete_day,
    daily.total_precipitation_mm >= {{ var('rainy_day_min_mm') }} as is_rainy_day,
    bands.category as cpcb_pm25_category,
    bands.category_rank as cpcb_pm25_category_rank
from daily
left join bands
    -- CPCB bands are whole numbers (0-30, 31-60, ...), so match on the rounded average
    on round(daily.avg_pm2_5_ugm3) between bands.pm25_min_ugm3 and bands.pm25_max_ugm3
