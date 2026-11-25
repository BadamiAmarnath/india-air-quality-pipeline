-- Which cities have the worst air? Average PM2.5 over the last 12 full months of data,
-- with how many days fell in each CPCB category.

with last_day as (
    select max(date_day) as max_day from {{ ref('fct_city_daily') }}
)

select
    c.city_name,
    c.region,
    round(avg(d.avg_pm2_5_ugm3), 1) as avg_pm2_5_ugm3,
    sum(case when d.cpcb_pm25_category in ('Poor', 'Very Poor', 'Severe') then 1 else 0 end) as poor_or_worse_days,
    sum(case when d.cpcb_pm25_category = 'Severe' then 1 else 0 end) as severe_days,
    sum(case when d.cpcb_pm25_category in ('Good', 'Satisfactory') then 1 else 0 end) as good_or_satisfactory_days,
    count(*) as days
from {{ ref('fct_city_daily') }} as d
join {{ ref('dim_city') }} as c on c.city_id = d.city_id
cross join last_day
where d.date_day > {{ dbt.dateadd('day', -365, 'last_day.max_day') }}
group by c.city_name, c.region
order by avg_pm2_5_ugm3 desc
