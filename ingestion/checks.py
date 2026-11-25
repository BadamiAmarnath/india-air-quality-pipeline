"""Row-count checks for one date, run as the last task of the daily DAG.

Usage::

    python -m ingestion.checks --date 2026-11-24

For 20 cities the expected counts are: 20 raw documents per source, 480 hourly rows
(20 x 24) in each staging model and in fct_city_hourly, and 20 complete days in
fct_city_daily. dbt tests check the whole history; this check makes sure the date the
run was about actually arrived end to end. Exit code 1 if any count is off.
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date

from ingestion.cli import configure_logging
from ingestion.config import HOURS_PER_DAY, get_settings, load_cities, parse_date, yesterday_ist
from ingestion.warehouse import Warehouse, connect_warehouse

log = logging.getLogger("ingestion.checks")


def expected_counts(n_cities: int) -> list[tuple[str, str, int]]:
    hourly = n_cities * HOURS_PER_DAY
    return [
        (
            "raw.air_quality_hourly",
            "select count(*) from raw.air_quality_hourly where data_date = ?",
            n_cities,
        ),
        ("raw.weather_hourly", "select count(*) from raw.weather_hourly where data_date = ?", n_cities),
        (
            "staging.stg_air_quality_hourly",
            "select count(*) from staging.stg_air_quality_hourly where date_ist = ?",
            hourly,
        ),
        (
            "staging.stg_weather_hourly",
            "select count(*) from staging.stg_weather_hourly where date_ist = ?",
            hourly,
        ),
        ("marts.fct_city_hourly", "select count(*) from marts.fct_city_hourly where date_day = ?", hourly),
        (
            "marts.fct_city_daily (complete days)",
            "select count(*) from marts.fct_city_daily where date_day = ? and is_complete_day",
            n_cities,
        ),
    ]


def run_checks(warehouse: Warehouse, data_date: date, n_cities: int) -> list[tuple[str, int, int]]:
    """Return (check name, expected, actual) for every check."""
    results = []
    for name, sql, expected in expected_counts(n_cities):
        _, rows = warehouse.fetch(sql, [data_date])
        results.append((name, expected, int(rows[0][0])))
    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--date", type=parse_date, default=None, help="YYYY-MM-DD (default: yesterday IST)")
    args = parser.parse_args(argv)
    configure_logging()

    data_date = args.date or yesterday_ist()
    settings = get_settings()
    warehouse = connect_warehouse(settings)
    try:
        results = run_checks(warehouse, data_date, len(load_cities()))
    finally:
        warehouse.close()

    failed = 0
    for name, expected, actual in results:
        ok = expected == actual
        failed += not ok
        log.info("%-4s %-38s expected %5d, found %5d", "OK" if ok else "FAIL", name, expected, actual)
    if failed:
        log.error("%d of %d row-count checks failed for %s", failed, len(results), data_date)
        return 1
    log.info("all %d row-count checks passed for %s (%s)", len(results), data_date, settings.warehouse)
    return 0


if __name__ == "__main__":
    sys.exit(main())
