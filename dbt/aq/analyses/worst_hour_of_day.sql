-- At what hour is the air worst? Average PM2.5 by hour of day (IST) in the smog months
-- (October to February), for every city and for all cities together.

with smog_season as (
    select h.*
    from {{ ref('fct_city_hourly') }} as h
    join {{ ref('dim_date') }} as dt on dt.date_day = h.date_day
    where dt.month in (10, 11, 12, 1, 2)
)

select
    hour_of_day,
    round(avg(pm2_5_ugm3), 1) as avg_pm2_5_all_cities,
    round(avg(case when city_id = 'delhi' then pm2_5_ugm3 end), 1) as avg_pm2_5_delhi,
    round(avg(wind_speed_kmh), 1) as avg_wind_speed_kmh
from smog_season
group by hour_of_day
order by hour_of_day
