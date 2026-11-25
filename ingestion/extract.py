"""Extract one day of hourly data for every city and save the raw API responses.

Usage::

    python -m ingestion.extract --date 2026-11-24                 # both sources
    python -m ingestion.extract --date 2026-11-24 --source weather
    python -m ingestion.extract                                   # yesterday (IST)

Writes ``data/raw/<source>/date=<date>/<city_id>.json``. Running it again for the same date
overwrites the same files, so re-runs are safe. Exits with code 1 if any city fails, after
trying every city, so the log shows the full picture and Airflow can retry the task.
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date
from pathlib import Path

import requests

from ingestion.cli import configure_logging, split_csv_arg
from ingestion.config import City, get_settings, load_cities, parse_date, today_ist, yesterday_ist
from ingestion.http_client import ApiRequestError, Throttle, get_json, new_session
from ingestion.open_meteo import (
    InvalidResponseError,
    Source,
    build_params,
    sources_from_arg,
    validate_response,
)
from ingestion.storage import build_envelope, utc_now_iso, write_raw_file

log = logging.getLogger("ingestion.extract")


class ExtractError(RuntimeError):
    pass


def extract_day(
    source: Source,
    data_date: date,
    cities: list[City],
    raw_dir: Path,
    *,
    session: requests.Session,
    today: date,
    throttle: Throttle | None = None,
    **get_json_kwargs,
) -> list[Path]:
    """Fetch ``data_date`` for each city and write one file per city. Returns the paths."""
    if data_date >= today:
        raise ExtractError(
            f"{data_date} is not over yet in IST (today is {today}); only past days are complete"
        )
    endpoint = source.endpoint_for(data_date, today)
    written: list[Path] = []
    failures: list[str] = []

    for city in cities:
        params = build_params(source, city, data_date, data_date)
        if throttle:
            throttle.wait()
        try:
            payload = get_json(session, endpoint, params, **get_json_kwargs)
            validate_response(payload, source, data_date, data_date)
        except (ApiRequestError, InvalidResponseError) as exc:
            log.error("[%s] %s %s failed: %s", source.name, city.city_id, data_date, exc)
            failures.append(f"{city.city_id}: {exc}")
            continue

        envelope = build_envelope(
            source=source.name,
            city=city,
            data_date=data_date,
            endpoint=endpoint,
            params=params,
            response=payload,
            extracted_at=utc_now_iso(),
        )
        written.append(write_raw_file(raw_dir, envelope))
        log.info("[%s] %-13s %s: 24 hours saved", source.name, city.city_id, data_date)

    if failures:
        raise ExtractError(
            f"[{source.name}] {len(failures)} of {len(cities)} cities failed for {data_date}: "
            + "; ".join(failures)
        )
    return written


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--date", type=parse_date, default=None, help="YYYY-MM-DD (default: yesterday IST)")
    parser.add_argument("--source", default="all", help="air_quality, weather or all (default)")
    parser.add_argument("--cities", default=None, help="comma-separated city ids (default: all)")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    configure_logging(args.verbose)

    settings = get_settings()
    data_date = args.date or yesterday_ist()
    cities = load_cities(only=split_csv_arg(args.cities))
    session = new_session()
    throttle = Throttle(min_interval=0.2)

    ok = True
    for source in sources_from_arg(args.source):
        try:
            files = extract_day(
                source,
                data_date,
                cities,
                settings.raw_dir,
                session=session,
                today=today_ist(),
                throttle=throttle,
            )
            log.info("[%s] wrote %d files for %s", source.name, len(files), data_date)
        except ExtractError as exc:
            log.error("%s", exc)
            ok = False
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
