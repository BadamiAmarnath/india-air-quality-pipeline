"""Loader tests against a real (temporary) DuckDB file, using the saved fixture day."""

import re
from datetime import date
from pathlib import Path

import pytest

from ingestion.config import get_settings, load_cities
from ingestion.load import run_load
from ingestion.open_meteo import SOURCES
from ingestion.storage import MissingRawFilesError, expected_raw_files
from ingestion.warehouse import DuckDBWarehouse, snowflake_date_regex

FIXTURE_RAW = Path(__file__).parent / "fixtures" / "raw"
DAY = date(2026, 11, 24)


@pytest.fixture
def settings(tmp_path, monkeypatch):
    monkeypatch.setenv("WAREHOUSE", "duckdb")
    monkeypatch.setenv("DUCKDB_PATH", str(tmp_path / "test.duckdb"))
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "data"))
    return get_settings()


def count(settings, sql):
    wh = DuckDBWarehouse(settings.duckdb_path)
    try:
        return wh.fetch(sql)[1][0][0]
    finally:
        wh.close()


def test_load_puts_one_row_per_city_per_source(settings):
    loaded = run_load(settings, list(SOURCES.values()), DAY, DAY, raw_dir=FIXTURE_RAW)
    assert loaded == {"air_quality": 20, "weather": 20}
    assert count(settings, "select count(*) from raw.cities") == 20
    assert count(settings, "select count(distinct city_id) from raw.weather_hourly") == 20


def test_loading_the_same_date_twice_keeps_the_same_rows(settings):
    sources = list(SOURCES.values())
    run_load(settings, sources, DAY, DAY, raw_dir=FIXTURE_RAW)
    run_load(settings, sources, DAY, DAY, raw_dir=FIXTURE_RAW)
    assert count(settings, "select count(*) from raw.air_quality_hourly") == 20
    assert count(settings, "select count(*) from raw.weather_hourly") == 20


def test_payload_is_stored_untouched(settings):
    run_load(settings, [SOURCES["air_quality"]], DAY, DAY, raw_dir=FIXTURE_RAW)
    wh = DuckDBWarehouse(settings.duckdb_path)
    try:
        _, rows = wh.fetch(
            "select payload ->> '$.timezone', json_array_length(payload, '$.hourly.time'), "
            "source_file from raw.air_quality_hourly where city_id = 'hyderabad'"
        )
    finally:
        wh.close()
    assert rows == [("Asia/Kolkata", 24, "air_quality/date=2026-11-24/hyderabad.json")]


def test_missing_files_stop_the_load_before_the_warehouse_is_touched(settings, tmp_path):
    with pytest.raises(MissingRawFilesError, match=r"40 air_quality raw file\(s\) missing"):
        run_load(
            settings, [SOURCES["air_quality"]], date(2026, 11, 22), date(2026, 11, 23), raw_dir=FIXTURE_RAW
        )
    assert not settings.duckdb_path.exists()


def test_expected_raw_files_lists_every_city(tmp_path):
    ids = [c.city_id for c in load_cities()]
    files = expected_raw_files(FIXTURE_RAW, "weather", DAY, DAY, ids)
    assert len(files) == 20


def test_snowflake_pattern_keeps_whole_months_short():
    assert snowflake_date_regex(date(2025, 1, 1), date(2025, 2, 2)) == (
        "(2025-01-[0-9]{2}|2025-02-01|2025-02-02)"
    )


def test_snowflake_pattern_matches_only_the_range():
    pattern = re.compile(
        f".*date={snowflake_date_regex(date(2024, 12, 30), date(2025, 2, 28))}/[^/]+[.]json[.]gz"
    )
    assert pattern.fullmatch("air_quality/date=2024-12-31/delhi.json.gz")
    assert pattern.fullmatch("air_quality/date=2025-01-15/delhi.json.gz")
    assert pattern.fullmatch("air_quality/date=2025-02-28/delhi.json.gz")
    assert not pattern.fullmatch("air_quality/date=2024-12-29/delhi.json.gz")
    assert not pattern.fullmatch("air_quality/date=2025-03-01/delhi.json.gz")
    # COPY may match against the path after the FROM location only; that must work too
    assert pattern.fullmatch("date=2025-01-15/delhi.json.gz")
    assert not pattern.fullmatch("date=2025-03-01/delhi.json.gz")
