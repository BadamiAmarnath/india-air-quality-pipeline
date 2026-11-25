"""What we ask Open-Meteo for, and the checks on what comes back.

Endpoints (free for non-commercial use, no API key):

- Air quality: https://air-quality-api.open-meteo.com/v1/air-quality
  CAMS global model, history back to mid-2022.
- Weather, recent days: https://api.open-meteo.com/v1/forecast
  Only accepts dates from about 3 months back.
- Weather, older days: https://historical-forecast-api.open-meteo.com/v1/forecast
  An archive of the same forecast models, so old and new rows are consistent.

Limits on the free tier: 600 calls a minute, 5,000 an hour, 10,000 a day. A request for
more than 2 weeks of data or more than 10 variables counts as several calls.
"""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass, field
from datetime import date

from ingestion.config import API_TIMEZONE, HOURS_PER_DAY, City

AIR_QUALITY_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
HISTORICAL_FORECAST_URL = "https://historical-forecast-api.open-meteo.com/v1/forecast"

# The forecast API rejected start dates more than ~93 days back when this was written
# ("allowed range from 2026-08-24" on 2026-11-25). Stay well inside that window.
FORECAST_API_MAX_PAST_DAYS = 80


class InvalidResponseError(ValueError):
    """The API answered, but the data is missing, empty or has the wrong shape."""


@dataclass(frozen=True)
class Source:
    name: str
    url: str
    variables: tuple[str, ...]
    history_url: str | None = None
    extra_params: dict[str, str] = field(default_factory=dict)

    def endpoint_for(self, start: date, today: date) -> str:
        """Pick the endpoint for a request that starts on ``start``."""
        if self.history_url and (today - start).days > FORECAST_API_MAX_PAST_DAYS:
            return self.history_url
        return self.url


AIR_QUALITY = Source(
    name="air_quality",
    url=AIR_QUALITY_URL,
    variables=(
        "pm2_5",
        "pm10",
        "nitrogen_dioxide",
        "sulphur_dioxide",
        "ozone",
        "carbon_monoxide",
        "us_aqi",
        "european_aqi",
    ),
    extra_params={"domains": "cams_global"},
)

WEATHER = Source(
    name="weather",
    url=FORECAST_URL,
    history_url=HISTORICAL_FORECAST_URL,
    variables=(
        "temperature_2m",
        "relative_humidity_2m",
        "precipitation",
        "rain",
        "wind_speed_10m",
        "wind_direction_10m",
        "surface_pressure",
        "cloud_cover",
    ),
)

SOURCES: dict[str, Source] = {s.name: s for s in (AIR_QUALITY, WEATHER)}


def sources_from_arg(value: str) -> list[Source]:
    """``"all"`` or a comma-separated list of source names."""
    if value == "all":
        return list(SOURCES.values())
    names = [v.strip() for v in value.split(",") if v.strip()]
    unknown = [n for n in names if n not in SOURCES]
    if unknown:
        raise ValueError(f"unknown source(s) {unknown}; choose from {list(SOURCES)} or 'all'")
    return [SOURCES[n] for n in names]


def build_params(source: Source, city: City, start: date, end: date) -> dict[str, str]:
    return {
        "latitude": f"{city.latitude:.4f}",
        "longitude": f"{city.longitude:.4f}",
        "hourly": ",".join(source.variables),
        "timezone": API_TIMEZONE,
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        **source.extra_params,
    }


def validate_response(payload: dict, source: Source, start: date, end: date) -> None:
    """Raise InvalidResponseError unless ``payload`` holds every hour of every day asked for."""
    if not isinstance(payload, dict):
        raise InvalidResponseError(f"expected a JSON object, got {type(payload).__name__}")
    if payload.get("error"):
        raise InvalidResponseError(f"API error: {payload.get('reason')}")

    hourly = payload.get("hourly")
    times = hourly.get("time") if isinstance(hourly, dict) else None
    if not times:
        raise InvalidResponseError(f"{source.name}: response has no hourly data (empty response)")

    expected_hours = ((end - start).days + 1) * HOURS_PER_DAY
    if len(times) != expected_hours:
        raise InvalidResponseError(
            f"{source.name}: expected {expected_hours} hourly rows for {start}..{end}, got {len(times)}"
        )
    if times[0] != f"{start.isoformat()}T00:00" or times[-1] != f"{end.isoformat()}T23:00":
        raise InvalidResponseError(
            f"{source.name}: hours run {times[0]}..{times[-1]}, not {start}T00:00..{end}T23:00"
        )

    missing = [v for v in source.variables if v not in hourly]
    if missing:
        raise InvalidResponseError(f"{source.name}: variables missing from response: {missing}")
    for var in source.variables:
        values = hourly[var]
        if len(values) != len(times):
            raise InvalidResponseError(
                f"{source.name}: {var} has {len(values)} values for {len(times)} hours"
            )
        if all(v is None for v in values):
            raise InvalidResponseError(f"{source.name}: {var} is empty (null for every hour)")


def split_by_day(payload: dict) -> OrderedDict[date, dict]:
    """Cut a multi-day response into one response per day, each shaped like a 1-day call."""
    hourly = payload["hourly"]
    times: list[str] = hourly["time"]
    meta = {k: v for k, v in payload.items() if k != "hourly"}

    days: OrderedDict[date, dict] = OrderedDict()
    start_idx = 0
    for idx in range(1, len(times) + 1):
        if idx == len(times) or times[idx][:10] != times[start_idx][:10]:
            day = date.fromisoformat(times[start_idx][:10])
            day_hourly = {key: values[start_idx:idx] for key, values in hourly.items()}
            days[day] = {**meta, "hourly": day_hourly}
            start_idx = idx
    return days
