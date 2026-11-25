"""Export the marts to CSV for the Tableau Public dashboard.

Usage::

    python -m ingestion.export_marts                  # writes dashboard/data/*.csv

Tableau Public cannot connect to Snowflake, so the dashboard reads these files. Each file
is already joined to the city and date attributes, so Tableau needs no joins.
"""

from __future__ import annotations

import argparse
import csv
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


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", default=str(PROJECT_ROOT / "dashboard" / "data"))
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
    finally:
        warehouse.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
