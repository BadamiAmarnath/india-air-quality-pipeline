import copy
from datetime import date

import pytest

from ingestion.open_meteo import (
    AIR_QUALITY,
    AIR_QUALITY_URL,
    FORECAST_URL,
    HISTORICAL_FORECAST_URL,
    WEATHER,
    InvalidResponseError,
    build_params,
    sources_from_arg,
    split_by_day,
    validate_response,
)

DAY = date(2026, 11, 24)


def test_real_responses_pass_validation(aq_day, weather_day):
    validate_response(aq_day, AIR_QUALITY, DAY, DAY)
    validate_response(weather_day, WEATHER, DAY, DAY)


def test_fixture_is_ist_and_has_24_hours(aq_day):
    assert aq_day["timezone"] == "Asia/Kolkata"
    assert aq_day["utc_offset_seconds"] == 19800
    assert len(aq_day["hourly"]["time"]) == 24


def test_empty_response_is_rejected(aq_day):
    aq_day["hourly"] = {"time": []}
    with pytest.raises(InvalidResponseError, match="empty response"):
        validate_response(aq_day, AIR_QUALITY, DAY, DAY)


def test_missing_hourly_block_is_rejected(aq_day):
    del aq_day["hourly"]
    with pytest.raises(InvalidResponseError, match="no hourly data"):
        validate_response(aq_day, AIR_QUALITY, DAY, DAY)


def test_wrong_number_of_hours_is_rejected(aq_day):
    for key in aq_day["hourly"]:
        aq_day["hourly"][key] = aq_day["hourly"][key][:23]
    with pytest.raises(InvalidResponseError, match="expected 24 hourly rows"):
        validate_response(aq_day, AIR_QUALITY, DAY, DAY)


def test_wrong_day_is_rejected(aq_day):
    with pytest.raises(InvalidResponseError, match="hours run"):
        validate_response(aq_day, AIR_QUALITY, date(2026, 11, 23), date(2026, 11, 23))


def test_missing_variable_is_rejected(aq_day):
    del aq_day["hourly"]["pm2_5"]
    with pytest.raises(InvalidResponseError, match="missing from response"):
        validate_response(aq_day, AIR_QUALITY, DAY, DAY)


def test_variable_that_is_all_null_is_rejected(aq_day):
    aq_day["hourly"]["pm2_5"] = [None] * 24
    with pytest.raises(InvalidResponseError, match="pm2_5 is empty"):
        validate_response(aq_day, AIR_QUALITY, DAY, DAY)


def test_some_nulls_are_allowed(aq_day):
    aq_day["hourly"]["pm2_5"][3] = None
    validate_response(aq_day, AIR_QUALITY, DAY, DAY)


def test_api_error_body_is_rejected():
    with pytest.raises(InvalidResponseError, match="Bad Request"):
        validate_response({"error": True, "reason": "Bad Request"}, AIR_QUALITY, DAY, DAY)


def two_day_payload(day_payload):
    payload = copy.deepcopy(day_payload)
    next_day = [t.replace("2026-11-24", "2026-11-25") for t in payload["hourly"]["time"]]
    payload["hourly"] = {
        key: (values + next_day if key == "time" else values + values)
        for key, values in payload["hourly"].items()
    }
    return payload


def test_split_by_day_gives_one_response_per_day(aq_day):
    days = split_by_day(two_day_payload(aq_day))
    assert list(days) == [date(2026, 11, 24), date(2026, 11, 25)]
    for day, payload in days.items():
        assert len(payload["hourly"]["time"]) == 24
        assert payload["hourly"]["time"][0] == f"{day}T00:00"
        assert payload["timezone"] == "Asia/Kolkata"
        validate_response(payload, AIR_QUALITY, day, day)
    assert days[date(2026, 11, 24)]["hourly"]["pm2_5"] == aq_day["hourly"]["pm2_5"]


def test_weather_endpoint_depends_on_how_old_the_date_is():
    today = date(2026, 11, 25)
    assert WEATHER.endpoint_for(date(2026, 11, 24), today) == FORECAST_URL
    assert WEATHER.endpoint_for(date(2026, 9, 10), today) == FORECAST_URL
    assert WEATHER.endpoint_for(date(2025, 1, 1), today) == HISTORICAL_FORECAST_URL


def test_air_quality_always_uses_one_endpoint():
    assert AIR_QUALITY.endpoint_for(date(2024, 1, 1), date(2026, 11, 25)) == AIR_QUALITY_URL


def test_build_params(cities):
    params = build_params(AIR_QUALITY, cities[0], DAY, DAY)
    assert params["timezone"] == "Asia/Kolkata"
    assert params["start_date"] == params["end_date"] == "2026-11-24"
    assert params["hourly"].split(",") == list(AIR_QUALITY.variables)
    assert params["domains"] == "cams_global"
    assert params["latitude"] == "17.3850"


def test_sources_from_arg():
    assert [s.name for s in sources_from_arg("all")] == ["air_quality", "weather"]
    assert [s.name for s in sources_from_arg("weather")] == ["weather"]
    with pytest.raises(ValueError, match="unknown source"):
        sources_from_arg("pollen")
