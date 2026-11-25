import copy
from datetime import date, timedelta

import pytest

from ingestion.backfill import backfill
from ingestion.config import month_chunks
from ingestion.open_meteo import AIR_QUALITY, WEATHER
from ingestion.storage import raw_file_path, read_raw_file

from .conftest import FakeResponse, RoutingSession

TODAY = date(2026, 11, 25)


def test_month_chunks_split_on_calendar_months():
    assert month_chunks(date(2024, 1, 15), date(2024, 3, 2)) == [
        (date(2024, 1, 15), date(2024, 1, 31)),
        (date(2024, 2, 1), date(2024, 2, 29)),  # 2024 is a leap year
        (date(2024, 3, 1), date(2024, 3, 2)),
    ]
    assert month_chunks(date(2026, 11, 24), date(2026, 11, 24)) == [(date(2026, 11, 24), date(2026, 11, 24))]


def payload_for(template: dict, start: date, end: date) -> dict:
    """Build an API-shaped payload for start..end by repeating one day's values."""
    payload = copy.deepcopy(template)
    days = (end - start).days + 1
    hourly = {}
    for key, values in template["hourly"].items():
        if key == "time":
            hourly[key] = [f"{start + timedelta(days=d)}T{h:02d}:00" for d in range(days) for h in range(24)]
        else:
            hourly[key] = values * days
    payload["hourly"] = hourly
    return payload


def fake_api(aq_day, weather_day):
    def handler(url, params):
        start = date.fromisoformat(params["start_date"])
        end = date.fromisoformat(params["end_date"])
        template = aq_day if "air-quality" in url else weather_day
        return FakeResponse(200, payload_for(template, start, end))

    return RoutingSession(handler)


def test_one_request_per_city_month_and_one_file_per_day(tmp_path, cities, aq_day, weather_day):
    session = fake_api(aq_day, weather_day)
    stats = backfill(
        [AIR_QUALITY, WEATHER],
        cities,
        date(2026, 10, 30),
        date(2026, 11, 2),
        tmp_path,
        session=session,
        today=TODAY,
    )

    # 2 sources x 2 cities x 2 months (Oct 30-31, Nov 1-2)
    assert stats["requests"] == 8
    assert stats["files_air_quality"] == stats["files_weather"] == 2 * 4
    envelope = read_raw_file(raw_file_path(tmp_path, "weather", date(2026, 11, 1), "delhi"))
    assert envelope["data_date"] == "2026-11-01"
    assert envelope["request"]["params"]["start_date"] == "2026-11-01"
    assert envelope["request"]["params"]["end_date"] == "2026-11-02"
    assert len(envelope["response"]["hourly"]["time"]) == 24
    assert envelope["response"]["hourly"]["time"][0] == "2026-11-01T00:00"


def test_old_weather_comes_from_the_historical_api(tmp_path, cities, aq_day, weather_day):
    session = fake_api(aq_day, weather_day)
    backfill(
        [WEATHER], cities[:1], date(2025, 1, 1), date(2025, 1, 2), tmp_path, session=session, today=TODAY
    )
    assert session.calls[0][0] == WEATHER.history_url


def test_second_run_skips_months_already_on_disk(tmp_path, cities, aq_day, weather_day):
    args = ([AIR_QUALITY], cities, date(2026, 11, 1), date(2026, 11, 3), tmp_path)
    backfill(*args, session=fake_api(aq_day, weather_day), today=TODAY)

    session = fake_api(aq_day, weather_day)
    stats = backfill(*args, session=session, today=TODAY)
    assert session.calls == []
    assert stats["chunks_skipped"] == 2


def test_overwrite_fetches_again(tmp_path, cities, aq_day, weather_day):
    args = ([AIR_QUALITY], cities[:1], date(2026, 11, 1), date(2026, 11, 3), tmp_path)
    backfill(*args, session=fake_api(aq_day, weather_day), today=TODAY)
    session = fake_api(aq_day, weather_day)
    backfill(*args, session=session, today=TODAY, overwrite=True)
    assert len(session.calls) == 1


def test_end_date_must_be_in_the_past(tmp_path, cities):
    with pytest.raises(ValueError, match="before today"):
        backfill([AIR_QUALITY], cities, date(2026, 11, 1), TODAY, tmp_path, session=None, today=TODAY)
