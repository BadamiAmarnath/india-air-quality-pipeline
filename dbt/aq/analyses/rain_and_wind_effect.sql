-- Does weather clean the air? Average daily PM2.5 on rainy vs dry days and by wind speed,
-- compared within the same city and month so that season and city do not skew it.

with days as (
    select
        d.city_id,
        dt.year_month,
        d.avg_pm2_5_ugm3,
        d.is_rainy_day,
        case
            when d.avg_wind_speed_kmh < 5 then '1: calm (<5 km/h)'
            when d.avg_wind_speed_kmh < 10 then '2: light (5-10 km/h)'
            when d.avg_wind_speed_kmh < 15 then '3: moderate (10-15 km/h)'
            else '4: windy (15+ km/h)'
        end as wind_band
    from {{ ref('fct_city_daily') }} as d
    join {{ ref('dim_date') }} as dt on dt.date_day = d.date_day
),

-- each day compared with the average for its own city and month
relative as (
    select
        days.*,
        avg_pm2_5_ugm3 / avg(avg_pm2_5_ugm3) over (partition by city_id, year_month) as pm25_vs_city_month
    from days
)

select 'rain' as factor, case when is_rainy_day then 'rainy day (>= 2.5 mm)' else 'dry day' end as bucket,
       count(*) as days, round(avg(avg_pm2_5_ugm3), 1) as avg_pm2_5_ugm3,
       round(100 * (avg(pm25_vs_city_month) - 1), 1) as pct_vs_city_month_average
from relative
group by 1, 2

union all

select 'wind', wind_band, count(*), round(avg(avg_pm2_5_ugm3), 1),
       round(100 * (avg(pm25_vs_city_month) - 1), 1)
from relative
group by 1, 2

order by factor, bucket
