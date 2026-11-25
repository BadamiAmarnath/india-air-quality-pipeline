-- Date dimension: one row per day, with the Indian (IMD) season.
--
-- IMD seasons: Winter = Jan-Feb, Summer (pre-monsoon) = Mar-May,
-- Monsoon (south-west) = Jun-Sep, Post-monsoon = Oct-Dec.

with days as (

    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="cast('" ~ var('date_spine_start') ~ "' as date)",
        end_date="cast('" ~ var('date_spine_end') ~ "' as date)"
    ) }}

),

parts as (

    select
        cast(date_day as date) as date_day,
        cast(extract(year from date_day) as integer) as year,
        cast(extract(month from date_day) as integer) as month,
        cast(extract(day from date_day) as integer) as day_of_month,
        cast({{ iso_day_of_week('date_day') }} as integer) as day_of_week
    from days

)

select
    date_day,
    year,
    month,
    case month
        when 1 then 'January' when 2 then 'February' when 3 then 'March'
        when 4 then 'April' when 5 then 'May' when 6 then 'June'
        when 7 then 'July' when 8 then 'August' when 9 then 'September'
        when 10 then 'October' when 11 then 'November' else 'December'
    end as month_name,
    cast(year as varchar) || '-' || lpad(cast(month as varchar), 2, '0') as year_month,
    {{ dbt.date_trunc('month', 'date_day') }} as month_start,
    day_of_month,
    day_of_week,
    case day_of_week
        when 1 then 'Monday' when 2 then 'Tuesday' when 3 then 'Wednesday'
        when 4 then 'Thursday' when 5 then 'Friday' when 6 then 'Saturday' else 'Sunday'
    end as weekday_name,
    day_of_week in (6, 7) as is_weekend,
    case
        when month in (1, 2) then 'Winter'
        when month in (3, 4, 5) then 'Summer'
        when month in (6, 7, 8, 9) then 'Monsoon'
        else 'Post-monsoon'
    end as season
from parts
