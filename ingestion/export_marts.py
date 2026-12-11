"""Export the marts to CSV for the Tableau Public dashboard.

Usage::

    python -m ingestion.export_marts                  # writes dashboard/data/*.csv

Tableau Public cannot connect to Snowflake, so the dashboard reads these files. Each file
is already joined to the city and date attributes, so Tableau needs no joins.
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import sys
from pathlib import Path

from ingestion.cli import configure_logging
from ingestion.config import PROJECT_ROOT, get_settings, resolve_path
from ingestion.warehouse import connect_warehouse

log = logging.getLogger("ingestion.export_marts")

EXPORTS = {
    "city_daily": """
        select
            d.date_day, c.city_id, c.city_name, c.state, c.region, c.is_coastal,
            c.latitude, c.longitude,
            dt.year, dt.month, dt.month_name, dt.year_month, dt.season, dt.weekday_name,
            d.avg_pm2_5_ugm3, d.max_pm2_5_ugm3, d.min_pm2_5_ugm3, d.avg_pm10_ugm3,
            d.avg_no2_ugm3, d.avg_so2_ugm3, d.avg_o3_ugm3, d.avg_co_ugm3, d.max_us_aqi,
            d.cpcb_pm25_category, d.cpcb_pm25_category_rank, d.hours_above_safe_limit,
            d.total_precipitation_mm, d.is_rainy_day, d.avg_wind_speed_kmh, d.max_wind_speed_kmh,
            d.avg_temperature_c, d.min_temperature_c, d.max_temperature_c,
            d.avg_relative_humidity_pct, d.hours_recorded, d.is_complete_day
        from marts.fct_city_daily d
        join marts.dim_city c on c.city_id = d.city_id
        join marts.dim_date dt on dt.date_day = d.date_day
        order by d.date_day, c.city_id
    """,
    "city_hour_of_day": """
        select
            r.city_id, c.city_name, c.region, r.year_month, r.season, r.hour_of_day,
            r.avg_pm2_5_ugm3, r.max_pm2_5_ugm3, r.avg_wind_speed_kmh, r.hours
        from marts.rpt_pm25_by_hour_of_day r
        join marts.dim_city c on c.city_id = r.city_id
        order by r.year_month, r.city_id, r.hour_of_day
    """,
}


def write_csv(path: Path, columns: list[str], rows: list[tuple]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        for row in rows:
            writer.writerow(round(v, 2) if isinstance(v, float) else v for v in row)


# Small aggregates for the web dashboard (docs/index.html, served by GitHub Pages).
# Every query has a full ORDER BY, so the same data always gives the same file and a
# re-run with no new data does not create a commit.
SITE_QUERIES = {
    "meta": """
        select cast(min(date_day) as varchar) as first_day, cast(max(date_day) as varchar) as last_day,
               count(distinct date_day) as days, count(distinct city_id) as cities,
               count(*) * 24 as hourly_rows
        from marts.fct_city_daily
    """,
    "ranking": """
        with last_day as (select max(date_day) as d from marts.fct_city_daily)
        select c.city_name as city, c.region,
               round(avg(f.avg_pm2_5_ugm3), 1) as avg_12m,
               round(avg(case when f.date_day > last_day.d - 30 then f.avg_pm2_5_ugm3 end), 1) as avg_30d
        from marts.fct_city_daily f
        join marts.dim_city c on c.city_id = f.city_id
        cross join last_day
        where f.date_day > last_day.d - 365
        group by c.city_name, c.region
        order by avg_12m desc, city
    """,
    "categories": """
        with last_day as (select max(date_day) as d from marts.fct_city_daily)
        select c.city_name as city, f.cpcb_pm25_category as category, count(*) as days
        from marts.fct_city_daily f
        join marts.dim_city c on c.city_id = f.city_id
        cross join last_day
        where f.date_day > last_day.d - 365
        group by c.city_name, f.cpcb_pm25_category
        order by city, category
    """,
    "heatmap": """
        select c.city_name as city, h.hour_of_day as hour, round(avg(h.pm2_5_ugm3), 1) as pm25
        from marts.fct_city_hourly h
        join marts.dim_city c on c.city_id = h.city_id
        join marts.dim_date d on d.date_day = h.date_day
        where d.month in (10, 11, 12, 1, 2)
        group by c.city_name, h.hour_of_day
        order by city, hour
    """,
    "monthly": """
        select c.city_name as city, d.year_month as month, round(avg(f.avg_pm2_5_ugm3), 1) as pm25
        from marts.fct_city_daily f
        join marts.dim_city c on c.city_id = f.city_id
        join marts.dim_date d on d.date_day = f.date_day
        group by c.city_name, d.year_month
        order by month, city
    """,
    "weather": """
        with days as (
            select f.city_id, d.year_month, f.avg_pm2_5_ugm3 as pm25, f.is_rainy_day,
                   case when f.avg_wind_speed_kmh < 5 then 'Calm (<5 km/h)'
                        when f.avg_wind_speed_kmh < 10 then 'Light (5-10)'
                        when f.avg_wind_speed_kmh < 15 then 'Moderate (10-15)'
                        else 'Windy (15+)' end as wind_band
            from marts.fct_city_daily f join marts.dim_date d on d.date_day = f.date_day
        ),
        rel as (
            select *, pm25 / avg(pm25) over (partition by city_id, year_month) as ratio from days
        )
        select 'wind' as factor, wind_band as bucket, count(*) as days,
               round(100 * (avg(ratio) - 1), 1) as pct_vs_normal
        from rel group by wind_band
        union all
        select 'rain', case when is_rainy_day then 'Rainy day (2.5+ mm)' else 'Dry day' end,
               count(*), round(100 * (avg(ratio) - 1), 1)
        from rel group by is_rainy_day
        order by factor, bucket
    """,
}


def write_site_data(warehouse, path: Path) -> None:
    data = {}
    for name, sql in SITE_QUERIES.items():
        columns, rows = warehouse.fetch(sql)
        records = [dict(zip(columns, row, strict=True)) for row in rows]
        data[name] = records[0] if name == "meta" else records
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, separators=(",", ":"), default=str), "utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", default=str(PROJECT_ROOT / "dashboard" / "data"))
    parser.add_argument("--site", default=str(PROJECT_ROOT / "docs" / "data.json"))
    args = parser.parse_args(argv)
    configure_logging()

    out_dir = resolve_path(args.out)
    warehouse = connect_warehouse(get_settings())
    try:
        for name, sql in EXPORTS.items():
            columns, rows = warehouse.fetch(sql)
            path = out_dir / f"{name}.csv"
            write_csv(path, columns, rows)
            log.info("wrote %s (%d rows)", path, len(rows))
        site_path = resolve_path(args.site)
        write_site_data(warehouse, site_path)
        log.info("wrote %s (web dashboard data)", site_path)
    finally:
        warehouse.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
