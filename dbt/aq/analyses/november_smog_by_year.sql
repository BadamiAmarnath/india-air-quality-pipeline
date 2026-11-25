-- November is peak smog season in North India. Compare Novembers year by year:
-- average PM2.5 and the number of Very Poor / Severe days per city.

select
    c.city_name,
    dt.year,
    round(avg(d.avg_pm2_5_ugm3), 1) as avg_pm2_5_ugm3,
    sum(case when d.cpcb_pm25_category in ('Very Poor', 'Severe') then 1 else 0 end) as very_poor_or_severe_days,
    sum(case when d.cpcb_pm25_category = 'Severe' then 1 else 0 end) as severe_days,
    count(*) as days_with_data
from {{ ref('fct_city_daily') }} as d
join {{ ref('dim_city') }} as c on c.city_id = d.city_id
join {{ ref('dim_date') }} as dt on dt.date_day = d.date_day
where dt.month = 11
group by c.city_name, dt.year
order by c.city_name, dt.year
