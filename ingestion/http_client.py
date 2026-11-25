"""HTTP GET with retries and exponential backoff.

Retried: network errors, timeouts, HTTP 429 (rate limit) and 5xx (server trouble).
Not retried: other 4xx answers. Those mean the request itself is wrong, so trying again
would give the same answer; we fail fast with the API's reason instead.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable

import requests

log = logging.getLogger(__name__)

USER_AGENT = "india-air-quality-pipeline/1.0 (python-requests)"
RATE_LIMIT_WAIT_SECONDS = 60  # Open-Meteo's tightest limit is per minute


class ApiRequestError(RuntimeError):
    """The request failed for good: a non-retryable answer, or retries ran out."""


def new_session() -> requests.Session:
    session = requests.Session()
    session.headers["User-Agent"] = USER_AGENT
    return session


def get_json(
    session: requests.Session,
    url: str,
    params: dict,
    *,
    max_attempts: int = 5,
    backoff_seconds: float = 2.0,
    timeout_seconds: float = 30.0,
    sleep: Callable[[float], None] = time.sleep,
) -> dict:
    """GET ``url`` and return the JSON body, retrying transient failures.

    Waits ``backoff_seconds * 2 ** (attempt - 1)`` between attempts (2s, 4s, 8s, 16s by
    default), and at least a minute after a 429, or longer if the server sends Retry-After.
    """
    last_problem = ""
    for attempt in range(1, max_attempts + 1):
        wait = backoff_seconds * 2 ** (attempt - 1)
        try:
            response = session.get(url, params=params, timeout=timeout_seconds)
        except (requests.ConnectionError, requests.Timeout) as exc:
            last_problem = f"{type(exc).__name__}: {exc}"
        else:
            if response.status_code == 200:
                try:
                    return response.json()
                except ValueError as exc:
                    raise ApiRequestError(f"{url} returned invalid JSON: {exc}") from exc

            reason = _reason(response)
            if response.status_code == 429:
                last_problem = f"HTTP 429 rate limited: {reason}"
                wait = max(wait, _retry_after(response) or RATE_LIMIT_WAIT_SECONDS)
            elif response.status_code >= 500:
                last_problem = f"HTTP {response.status_code}: {reason}"
            else:
                raise ApiRequestError(f"HTTP {response.status_code} from {url}: {reason}")

        if attempt == max_attempts:
            break
        log.warning("attempt %d/%d failed (%s); retrying in %.0fs", attempt, max_attempts, last_problem, wait)
        sleep(wait)

    raise ApiRequestError(f"giving up on {url} after {max_attempts} attempts: {last_problem}")


def _reason(response: requests.Response) -> str:
    try:
        body = response.json()
        if isinstance(body, dict) and body.get("reason"):
            return str(body["reason"])
    except ValueError:
        pass
    return response.text[:200] or response.reason or "no details"


def _retry_after(response: requests.Response) -> float | None:
    value = response.headers.get("Retry-After")
    try:
        return float(value) if value else None
    except ValueError:
        return None


class Throttle:
    """Keep at least ``min_interval`` seconds between calls, to stay under rate limits."""

    def __init__(
        self,
        min_interval: float,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.min_interval = min_interval
        self._clock = clock
        self._sleep = sleep
        self._last: float | None = None

    def wait(self) -> None:
        now = self._clock()
        if self._last is not None:
            remaining = self.min_interval - (now - self._last)
            if remaining > 0:
                self._sleep(remaining)
                now = self._clock()
        self._last = now
