-- Reporting model for the dashboard heatmap: average PM2.5 by city, month and hour of
-- day. Small enough to export to CSV (the hourly fact table is not).

with hourly as (

    select * from {{ ref('fct_city_hourly') }}

),

dates as (

    select date_day, year_month, season from {{ ref('dim_date') }}

)

select
    hourly.city_id,
    dates.year_month,
    dates.season,
    hourly.hour_of_day,
    avg(hourly.pm2_5_ugm3) as avg_pm2_5_ugm3,
    max(hourly.pm2_5_ugm3) as max_pm2_5_ugm3,
    avg(hourly.wind_speed_kmh) as avg_wind_speed_kmh,
    count(*) as hours
from hourly
inner join dates on dates.date_day = hourly.date_day
group by hourly.city_id, dates.year_month, dates.season, hourly.hour_of_day
