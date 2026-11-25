"""Load history once: request whole months per city, then split them into daily files.

Usage::

    python -m ingestion.backfill --start 2025-01-01 --end 2026-11-24
    python -m ingestion.backfill --start 2025-01-01 --end 2026-11-24 --load   # then load it

Why not one Airflow run per day? 23 months x 20 cities x 2 sources would be ~28,000 API
calls and ~700 DAG runs. Asking for a month at a time needs ~900 calls and finishes in
minutes. The daily files it writes look exactly like the ones ``extract`` writes, so the
loader and dbt cannot tell the difference.

The backfill can be stopped and started again: by default a city-month whose daily files
already exist is skipped (``--overwrite`` fetches everything again).
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections import Counter
from datetime import date
from pathlib import Path

import requests

from ingestion.cli import configure_logging, split_csv_arg
from ingestion.config import (
    City,
    date_range,
    get_settings,
    load_cities,
    month_chunks,
    parse_date,
    today_ist,
)
from ingestion.http_client import ApiRequestError, Throttle, get_json, new_session
from ingestion.open_meteo import (
    InvalidResponseError,
    Source,
    build_params,
    sources_from_arg,
    split_by_day,
    validate_response,
)
from ingestion.storage import build_envelope, raw_file_path, utc_now_iso, write_raw_file

log = logging.getLogger("ingestion.backfill")

# ~2.2 "API calls" per monthly request (Open-Meteo counts every 2 weeks as one call);
# 0.5 s apart keeps us far below the 600 calls/minute limit.
SECONDS_BETWEEN_REQUESTS = 0.5


def backfill(
    sources: list[Source],
    cities: list[City],
    start: date,
    end: date,
    raw_dir: Path,
    *,
    session: requests.Session,
    today: date,
    overwrite: bool = False,
    throttle: Throttle | None = None,
    **get_json_kwargs,
) -> Counter:
    if end >= today:
        raise ValueError(f"end date {end} must be before today ({today} IST)")
    stats: Counter = Counter()
    chunks = month_chunks(start, end)

    for source in sources:
        for city in cities:
            for chunk_start, chunk_end in chunks:
                days = date_range(chunk_start, chunk_end)
                if not overwrite and all(
                    raw_file_path(raw_dir, source.name, d, city.city_id).exists() for d in days
                ):
                    stats["chunks_skipped"] += 1
                    continue

                endpoint = source.endpoint_for(chunk_start, today)
                params = build_params(source, city, chunk_start, chunk_end)
                if throttle:
                    throttle.wait()
                try:
                    payload = get_json(session, endpoint, params, **get_json_kwargs)
                    validate_response(payload, source, chunk_start, chunk_end)
                except (ApiRequestError, InvalidResponseError) as exc:
                    log.error(
                        "[%s] %s %s..%s failed: %s", source.name, city.city_id, chunk_start, chunk_end, exc
                    )
                    stats["chunks_failed"] += 1
                    continue

                extracted_at = utc_now_iso()
                for day, day_payload in split_by_day(payload).items():
                    write_raw_file(
                        raw_dir,
                        build_envelope(
                            source=source.name,
                            city=city,
                            data_date=day,
                            endpoint=endpoint,
                            params=params,
                            response=day_payload,
                            extracted_at=extracted_at,
                        ),
                    )
                    stats[f"files_{source.name}"] += 1
                stats["requests"] += 1
                log.debug(
                    "[%s] %s %s..%s: %d days", source.name, city.city_id, chunk_start, chunk_end, len(days)
                )
            log.info("[%s] %-13s done (%s..%s)", source.name, city.city_id, start, end)
    return stats


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", type=parse_date, required=True)
    parser.add_argument("--end", type=parse_date, required=True)
    parser.add_argument("--source", default="all", help="air_quality, weather or all (default)")
    parser.add_argument("--cities", default=None, help="comma-separated city ids (default: all)")
    parser.add_argument("--overwrite", action="store_true", help="fetch again even if files exist")
    parser.add_argument("--load", action="store_true", help="load the range into the warehouse after")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    configure_logging(args.verbose)

    settings = get_settings()
    stats = backfill(
        sources_from_arg(args.source),
        load_cities(only=split_csv_arg(args.cities)),
        args.start,
        args.end,
        settings.raw_dir,
        session=new_session(),
        today=today_ist(),
        overwrite=args.overwrite,
        throttle=Throttle(SECONDS_BETWEEN_REQUESTS),
    )
    log.info("backfill finished: %s", dict(sorted(stats.items())))
    if stats["chunks_failed"]:
        log.error(
            "%d city-months failed; run the same command again to retry just those", stats["chunks_failed"]
        )
        return 1

    if args.load:
        from ingestion.load import main as load_main

        # The loader always loads every city: it replaces whole dates, so loading a
        # subset of cities would delete the others' rows for those dates.
        return load_main(
            ["--start", args.start.isoformat(), "--end", args.end.isoformat(), "--source", args.source]
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
