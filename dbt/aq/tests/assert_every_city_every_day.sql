-- Every day in the fact table must have data for every city in dim_city.
-- Returns the days that are missing cities (the test fails if any row comes back).

with city_count as (

    select count(*) as n_cities from {{ ref('dim_city') }}

),

cities_per_day as (

    select date_day, count(distinct city_id) as n_cities
    from {{ ref('fct_city_hourly') }}
    group by date_day

)

select
    cities_per_day.date_day,
    cities_per_day.n_cities as cities_found,
    city_count.n_cities as cities_expected
from cities_per_day
cross join city_count
where cities_per_day.n_cities != city_count.n_cities
