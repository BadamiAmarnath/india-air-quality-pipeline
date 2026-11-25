"""Pipeline settings, read from environment variables.

A ``.env`` file at the repo root is loaded automatically (it is git-ignored). In Docker the
same file is handed to the Airflow containers with ``env_file``, so local runs and Airflow
runs use the same settings. Relative paths are resolved against the repo root, which makes
the same ``.env`` work on Windows and inside the Linux containers.
"""

from __future__ import annotations

import calendar
import csv
import os
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env", override=False)

IST = ZoneInfo("Asia/Kolkata")
API_TIMEZONE = "Asia/Kolkata"  # Open-Meteo returns hourly times in this zone (no DST in India)
HOURS_PER_DAY = 24

CITIES_CSV = PROJECT_ROOT / "ingestion" / "cities.csv"
SQL_DIR = PROJECT_ROOT / "ingestion" / "sql"
DBT_PROJECT_DIR = PROJECT_ROOT / "dbt" / "aq"

WAREHOUSES = ("duckdb", "snowflake")


def resolve_path(value: str | Path) -> Path:
    """Return an absolute path; relative paths are taken from the repo root."""
    path = Path(value)
    return path if path.is_absolute() else PROJECT_ROOT / path


@dataclass(frozen=True)
class SnowflakeSettings:
    account: str
    user: str
    role: str
    warehouse: str
    database: str
    private_key_path: Path
    private_key_passphrase: str | None


@dataclass(frozen=True)
class Settings:
    warehouse: str
    data_dir: Path
    duckdb_path: Path
    snowflake: SnowflakeSettings

    @property
    def raw_dir(self) -> Path:
        return self.data_dir / "raw"


def get_settings() -> Settings:
    warehouse = os.getenv("WAREHOUSE", "duckdb").strip().lower()
    if warehouse not in WAREHOUSES:
        raise ValueError(f"WAREHOUSE must be one of {WAREHOUSES}, got {warehouse!r}")
    return Settings(
        warehouse=warehouse,
        data_dir=resolve_path(os.getenv("DATA_DIR", "data")),
        duckdb_path=resolve_path(os.getenv("DUCKDB_PATH", "data/warehouse/aq.duckdb")),
        snowflake=SnowflakeSettings(
            account=os.getenv("SNOWFLAKE_ACCOUNT", "").strip(),
            user=os.getenv("SNOWFLAKE_USER", "SVC_AQ_PIPELINE").strip(),
            role=os.getenv("SNOWFLAKE_ROLE", "AQ_PIPELINE_ROLE").strip(),
            warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "AQ_WH").strip(),
            database=os.getenv("SNOWFLAKE_DATABASE", "AQ_DB").strip(),
            private_key_path=resolve_path(
                os.getenv("SNOWFLAKE_PRIVATE_KEY_PATH", "secrets/snowflake_key.p8")
            ),
            private_key_passphrase=os.getenv("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE") or None,
        ),
    )


@dataclass(frozen=True)
class City:
    city_id: str
    city_name: str
    state: str
    region: str
    latitude: float
    longitude: float
    is_coastal: bool


def load_cities(path: Path = CITIES_CSV, only: list[str] | None = None) -> list[City]:
    """Read the city list. ``only`` keeps just the given city ids (useful for quick tests)."""
    with open(path, newline="", encoding="utf-8") as f:
        cities = [
            City(
                city_id=row["city_id"].strip(),
                city_name=row["city_name"].strip(),
                state=row["state"].strip(),
                region=row["region"].strip(),
                latitude=float(row["latitude"]),
                longitude=float(row["longitude"]),
                is_coastal=row["is_coastal"].strip().lower() == "true",
            )
            for row in csv.DictReader(f)
        ]
    ids = [c.city_id for c in cities]
    if len(ids) != len(set(ids)):
        raise ValueError(f"duplicate city_id in {path}")
    for c in cities:
        if not (6 <= c.latitude <= 38 and 68 <= c.longitude <= 98):
            raise ValueError(f"{c.city_id}: coordinates are outside India")
    if only:
        unknown = sorted(set(only) - set(ids))
        if unknown:
            raise ValueError(f"unknown city ids: {unknown}")
        cities = [c for c in cities if c.city_id in only]
    return cities


def today_ist() -> date:
    return datetime.now(IST).date()


def yesterday_ist() -> date:
    return today_ist() - timedelta(days=1)


def parse_date(value: str) -> date:
    return date.fromisoformat(value)


def date_range(start: date, end: date) -> list[date]:
    if end < start:
        raise ValueError(f"end date {end} is before start date {start}")
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


def month_chunks(start: date, end: date) -> list[tuple[date, date]]:
    """Split ``start..end`` into calendar-month pieces (the first and last may be partial)."""
    if end < start:
        raise ValueError(f"end date {end} is before start date {start}")
    chunks = []
    current = start
    while current <= end:
        last_day = calendar.monthrange(current.year, current.month)[1]
        chunk_end = min(date(current.year, current.month, last_day), end)
        chunks.append((current, chunk_end))
        current = chunk_end + timedelta(days=1)
    return chunks
