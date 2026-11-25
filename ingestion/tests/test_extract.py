import json
from datetime import date

import pytest

from ingestion.extract import ExtractError, extract_day
from ingestion.open_meteo import AIR_QUALITY, WEATHER
from ingestion.storage import raw_file_path

from .conftest import FakeResponse, RoutingSession, no_sleep

DAY = date(2026, 11, 24)
TODAY = date(2026, 11, 25)


def test_writes_one_envelope_file_per_city(tmp_path, cities, aq_day):
    session = RoutingSession(lambda url, params: FakeResponse(200, aq_day))
    files = extract_day(AIR_QUALITY, DAY, cities, tmp_path, session=session, today=TODAY)

    assert files == [raw_file_path(tmp_path, "air_quality", DAY, c.city_id) for c in cities]
    assert files[0].as_posix().endswith("air_quality/date=2026-11-24/hyderabad.json")
    envelope = json.loads(files[0].read_text("utf-8"))
    assert envelope["source"] == "air_quality"
    assert envelope["city_id"] == "hyderabad"
    assert envelope["data_date"] == "2026-11-24"
    assert envelope["extracted_at"].endswith("Z")
    assert envelope["request"]["params"]["start_date"] == "2026-11-24"
    assert envelope["response"] == aq_day


def test_one_api_call_per_city_with_that_citys_coordinates(tmp_path, cities, weather_day):
    session = RoutingSession(lambda url, params: FakeResponse(200, weather_day))
    extract_day(WEATHER, DAY, cities, tmp_path, session=session, today=TODAY)
    assert [p["latitude"] for _, p in session.calls] == ["17.3850", "28.6139"]
    assert all(url == WEATHER.url for url, _ in session.calls)


def test_rerun_overwrites_the_same_files(tmp_path, cities, aq_day):
    session = RoutingSession(lambda url, params: FakeResponse(200, aq_day))
    first = extract_day(AIR_QUALITY, DAY, cities, tmp_path, session=session, today=TODAY)
    second = extract_day(AIR_QUALITY, DAY, cities, tmp_path, session=session, today=TODAY)
    assert first == second
    assert len(list(tmp_path.rglob("*.json"))) == len(cities)


def test_refuses_a_day_that_is_not_over(tmp_path, cities):
    with pytest.raises(ExtractError, match="not over yet"):
        extract_day(AIR_QUALITY, TODAY, cities, tmp_path, session=None, today=TODAY)


def test_empty_response_fails_with_a_clear_message(tmp_path, cities, aq_day):
    aq_day["hourly"] = {"time": []}
    session = RoutingSession(lambda url, params: FakeResponse(200, aq_day))
    with pytest.raises(ExtractError, match="empty response"):
        extract_day(AIR_QUALITY, DAY, cities, tmp_path, session=session, today=TODAY)


def test_other_cities_still_saved_when_one_fails(tmp_path, cities, aq_day):
    def handler(url, params):
        if params["latitude"] == "28.6139":  # Delhi
            return FakeResponse(400, {"error": True, "reason": "Bad Request"})
        return FakeResponse(200, aq_day)

    with pytest.raises(ExtractError, match=r"1 of 2 cities failed.*delhi"):
        extract_day(
            AIR_QUALITY, DAY, cities, tmp_path, session=RoutingSession(handler), today=TODAY, sleep=no_sleep
        )
    assert raw_file_path(tmp_path, "air_quality", DAY, "hyderabad").exists()
    assert not raw_file_path(tmp_path, "air_quality", DAY, "delhi").exists()
