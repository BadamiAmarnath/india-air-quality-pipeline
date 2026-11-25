"""Load raw files for a date (or range) into the warehouse RAW tables.

Usage::

    python -m ingestion.load --date 2026-11-24
    python -m ingestion.load --start 2025-01-01 --end 2026-11-24
    python -m ingestion.load --date 2026-11-24 --source weather

The warehouse comes from WAREHOUSE in .env (duckdb or snowflake). Every city must have a
file for every date; otherwise nothing is loaded and the error lists what is missing.
Loading a date again replaces that date's rows, so the row count stays the same.
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date
from pathlib import Path

from ingestion.cli import configure_logging
from ingestion.config import Settings, get_settings, load_cities, parse_date, resolve_path, yesterday_ist
from ingestion.open_meteo import Source, sources_from_arg
from ingestion.storage import MissingRawFilesError, expected_raw_files
from ingestion.warehouse import LoadError, connect_warehouse

log = logging.getLogger("ingestion.load")


def run_load(
    settings: Settings, sources: list[Source], start: date, end: date, raw_dir: Path | None = None
) -> dict[str, int]:
    raw_dir = raw_dir or settings.raw_dir
    cities = load_cities()
    city_ids = [c.city_id for c in cities]
    # Check every file is there before touching the warehouse.
    files = {s.name: expected_raw_files(raw_dir, s.name, start, end, city_ids) for s in sources}

    loaded: dict[str, int] = {}
    warehouse = connect_warehouse(settings)
    try:
        warehouse.ensure_raw_objects()
        warehouse.load_cities(cities)
        for source_name, source_files in files.items():
            loaded[source_name] = warehouse.load_raw(source_name, start, end, source_files)
            log.info(
                "[%s] %s: loaded %d rows for %s..%s (%d cities x %d days)",
                source_name,
                warehouse.name,
                loaded[source_name],
                start,
                end,
                len(city_ids),
                (end - start).days + 1,
            )
    finally:
        warehouse.close()
    return loaded


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--date", type=parse_date, help="one date, YYYY-MM-DD (default: yesterday IST)")
    parser.add_argument("--start", type=parse_date, help="first date of a range")
    parser.add_argument("--end", type=parse_date, help="last date of a range")
    parser.add_argument("--source", default="all", help="air_quality, weather or all (default)")
    parser.add_argument("--raw-dir", default=None, help="folder with raw files (default: DATA_DIR/raw)")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    configure_logging(args.verbose)

    if args.date and (args.start or args.end):
        parser.error("use either --date or --start/--end")
    if bool(args.start) != bool(args.end):
        parser.error("--start and --end go together")
    start = args.start or args.date or yesterday_ist()
    end = args.end or args.date or start

    raw_dir = resolve_path(args.raw_dir) if args.raw_dir else None
    try:
        run_load(get_settings(), sources_from_arg(args.source), start, end, raw_dir)
    except (MissingRawFilesError, LoadError) as exc:
        log.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
