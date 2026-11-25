"""Raw files on disk: one JSON file per source, city and day.

Layout (Hive-style ``date=`` folders, the same shape the files keep in the Snowflake stage)::

    data/raw/air_quality/date=2026-11-24/delhi.json
    data/raw/weather/date=2026-11-24/delhi.json

Each file is an *envelope*: our own metadata plus the untouched API response, so a file
explains itself (which city, which day, which request) without relying on its path.
"""

from __future__ import annotations

import json
import os
from datetime import UTC, date, datetime
from pathlib import Path

from ingestion.config import City, date_range


def raw_file_path(raw_dir: Path, source: str, data_date: date, city_id: str) -> Path:
    return raw_dir / source / f"date={data_date.isoformat()}" / f"{city_id}.json"


def utc_now_iso() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def build_envelope(
    *,
    source: str,
    city: City,
    data_date: date,
    endpoint: str,
    params: dict,
    response: dict,
    extracted_at: str,
) -> dict:
    return {
        "source": source,
        "city_id": city.city_id,
        "data_date": data_date.isoformat(),
        "extracted_at": extracted_at,
        "request": {"url": endpoint, "params": params},
        "response": response,
    }


def write_raw_file(raw_dir: Path, envelope: dict) -> Path:
    """Write the envelope; replaces any earlier file for the same source/city/day."""
    path = raw_file_path(
        raw_dir, envelope["source"], date.fromisoformat(envelope["data_date"]), envelope["city_id"]
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    # Write to a temp file, then rename: a crash never leaves a half-written file behind.
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(envelope, separators=(",", ":"), ensure_ascii=False), "utf-8")
    os.replace(tmp, path)
    return path


def read_raw_file(path: Path) -> dict:
    return json.loads(path.read_text("utf-8"))


class MissingRawFilesError(RuntimeError):
    pass


def expected_raw_files(raw_dir: Path, source: str, start: date, end: date, city_ids: list[str]) -> list[Path]:
    """All files for the range, or MissingRawFilesError naming the ones that are missing."""
    files, missing = [], []
    for day in date_range(start, end):
        for city_id in city_ids:
            path = raw_file_path(raw_dir, source, day, city_id)
            (files if path.exists() else missing).append(path)
    if missing:
        examples = ", ".join(f"{p.parent.name}/{p.name}" for p in missing[:5])
        raise MissingRawFilesError(
            f"{len(missing)} {source} raw file(s) missing for {start}..{end} (e.g. {examples}). "
            f"Run the extract or backfill for these dates first."
        )
    return files
