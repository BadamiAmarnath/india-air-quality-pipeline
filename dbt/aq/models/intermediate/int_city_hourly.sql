-- Air quality and weather side by side: one row per city per hour.
-- A full outer join keeps an hour even if one source is missing it, and the has_* flags
-- show which side is there, so gaps stay visible instead of silently disappearing.

with air_quality as (

    select * from {{ ref('stg_air_quality_hourly') }}

),

weather as (

    select * from {{ ref('stg_weather_hourly') }}

)

select
    coalesce(aq.city_id, wx.city_id) as city_id,
    coalesce(aq.hour_ts_ist, wx.hour_ts_ist) as hour_ts_ist,
    coalesce(aq.hour_ts_utc, wx.hour_ts_utc) as hour_ts_utc,
    coalesce(aq.date_ist, wx.date_ist) as date_ist,

    aq.pm2_5_ugm3,
    aq.pm10_ugm3,
    aq.no2_ugm3,
    aq.so2_ugm3,
    aq.o3_ugm3,
    aq.co_ugm3,
    aq.us_aqi,
    aq.european_aqi,

    wx.temperature_c,
    wx.relative_humidity_pct,
    wx.precipitation_mm,
    wx.rain_mm,
    wx.wind_speed_kmh,
    wx.wind_direction_deg,
    wx.surface_pressure_hpa,
    wx.cloud_cover_pct,

    aq.city_id is not null as has_air_quality,
    wx.city_id is not null as has_weather

from air_quality as aq
full outer join weather as wx
    on aq.city_id = wx.city_id
    and aq.hour_ts_ist = wx.hour_ts_ist
