import pytest
import requests

from ingestion.http_client import ApiRequestError, Throttle, get_json

from .conftest import FakeResponse, FakeSession


def run(session, **kwargs):
    sleeps: list[float] = []
    result = get_json(session, "https://api.test/x", {"a": "1"}, sleep=sleeps.append, **kwargs)
    return result, sleeps


def test_returns_json_on_success():
    result, sleeps = run(FakeSession([FakeResponse(200, {"ok": True})]))
    assert result == {"ok": True}
    assert sleeps == []


def test_retries_server_errors_with_exponential_backoff():
    session = FakeSession(
        [
            FakeResponse(503, {"reason": "busy"}),
            FakeResponse(500, {"reason": "oops"}),
            FakeResponse(200, {"ok": True}),
        ]
    )
    result, sleeps = run(session, backoff_seconds=2)
    assert result == {"ok": True}
    assert sleeps == [2, 4]
    assert len(session.calls) == 3


def test_retries_network_errors():
    session = FakeSession(
        [requests.ConnectionError("down"), requests.Timeout("slow"), FakeResponse(200, {"ok": 1})]
    )
    result, sleeps = run(session, backoff_seconds=1)
    assert result == {"ok": 1}
    assert sleeps == [1, 2]


def test_rate_limit_waits_at_least_a_minute():
    session = FakeSession(
        [FakeResponse(429, {"reason": "Minutely API request limit exceeded"}), FakeResponse(200, {"ok": 1})]
    )
    _, sleeps = run(session, backoff_seconds=2)
    assert sleeps == [60]


def test_rate_limit_respects_retry_after_header():
    session = FakeSession(
        [FakeResponse(429, {}, headers={"Retry-After": "90"}), FakeResponse(200, {"ok": 1})]
    )
    _, sleeps = run(session)
    assert sleeps == [90]


def test_bad_request_fails_fast_with_the_api_reason():
    reason = "Parameter 'start_date' is out of allowed range"
    session = FakeSession([FakeResponse(400, {"error": True, "reason": reason})])
    with pytest.raises(ApiRequestError, match="out of allowed range"):
        run(session)
    assert len(session.calls) == 1


def test_gives_up_after_max_attempts():
    session = FakeSession([FakeResponse(502, {})] * 3)
    with pytest.raises(ApiRequestError, match="after 3 attempts"):
        run(session, max_attempts=3, backoff_seconds=1)
    assert len(session.calls) == 3


def test_throttle_spaces_calls():
    now = [100.0]
    slept: list[float] = []

    def sleep(seconds):
        slept.append(seconds)
        now[0] += seconds

    throttle = Throttle(0.5, clock=lambda: now[0], sleep=sleep)
    throttle.wait()  # first call: no wait
    now[0] += 0.2
    throttle.wait()  # 0.2 s later: waits the remaining 0.3 s
    now[0] += 1.0
    throttle.wait()  # 1 s later: no wait
    assert slept == [pytest.approx(0.3)]
