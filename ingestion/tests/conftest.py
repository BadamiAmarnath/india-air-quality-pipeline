"""Shared test helpers. Tests never call the real API: they use saved responses in fixtures/."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from ingestion.config import City

FIXTURES = Path(__file__).parent / "fixtures"


def load_fixture(name: str) -> dict:
    return json.loads((FIXTURES / "api" / name).read_text("utf-8"))


class FakeResponse:
    def __init__(self, status_code: int = 200, body=None, headers: dict | None = None):
        self.status_code = status_code
        self._body = body
        self.headers = headers or {}
        self.reason = "fake"
        self.text = json.dumps(body) if body is not None else ""

    def json(self):
        if isinstance(self._body, Exception):
            raise self._body
        return self._body


class FakeSession:
    """Answers GETs from a list of responses (or exceptions), recording each call."""

    def __init__(self, responses):
        self.responses = list(responses)
        self.calls: list[tuple[str, dict]] = []

    def get(self, url, params=None, timeout=None):
        self.calls.append((url, dict(params or {})))
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


class RoutingSession:
    """Answers GETs with ``handler(url, params)``, recording each call."""

    def __init__(self, handler):
        self.handler = handler
        self.calls: list[tuple[str, dict]] = []

    def get(self, url, params=None, timeout=None):
        self.calls.append((url, dict(params or {})))
        result = self.handler(url, dict(params or {}))
        if isinstance(result, Exception):
            raise result
        return result


@pytest.fixture
def aq_day() -> dict:
    return load_fixture("air_quality_hyderabad_2026-11-24.json")


@pytest.fixture
def weather_day() -> dict:
    return load_fixture("weather_hyderabad_2026-11-24.json")


@pytest.fixture
def cities() -> list[City]:
    return [
        City("hyderabad", "Hyderabad", "Telangana", "South", 17.385, 78.4867, False),
        City("delhi", "Delhi", "Delhi", "North", 28.6139, 77.209, False),
    ]


def no_sleep(_seconds: float) -> None:
    pass
