"""Open-Meteo hourly client with retries.

Retry policy:
  - 429 and 5xx, timeouts and connection errors → retry with exponential backoff + jitter
    (honours Retry-After when the server sends it).
  - any other 4xx → fail immediately: a bad request does not fix itself, retrying only hides it.
"""

from __future__ import annotations

import logging
import random
import time
from collections.abc import Callable, Sequence
from datetime import datetime

import httpx

from .cities import City

log = logging.getLogger("weather")

DEFAULT_URL = "https://api.open-meteo.com/v1/forecast"
HOURLY_VARS = ("temperature_2m", "relative_humidity_2m", "precipitation", "rain", "weather_code", "wind_speed_10m")


class ApiError(Exception):
    """The API could not be read (after retries, or a non-retryable error)."""


class ApiThrottled(ApiError):
    """Still rate-limited (HTTP 429) on the last attempt. The provider's quota, not a fault in this pipeline:
    the window is retried by the next run, and the weather STALE alert fires if it lasts over 2 h."""


class OpenMeteoClient:
    def __init__(self, base_url: str = DEFAULT_URL, http: httpx.Client | None = None, max_attempts: int = 5,
                 sleep: Callable[[float], None] = time.sleep, backoff_base: float = 2.0, backoff_cap: float = 30.0):
        self.base_url = base_url
        self.http = http or httpx.Client(timeout=httpx.Timeout(20.0))
        self.max_attempts = max_attempts
        self.sleep = sleep
        self.backoff_base = backoff_base
        self.backoff_cap = backoff_cap

    def params(self, cities: Sequence[City], start_hour: datetime, end_hour: datetime) -> dict[str, str]:
        """start_hour and end_hour are both inclusive, in UTC."""
        return {
            "latitude": ",".join(f"{c.latitude}" for c in cities),
            "longitude": ",".join(f"{c.longitude}" for c in cities),
            "hourly": ",".join(HOURLY_VARS),
            "timezone": "GMT",
            "start_hour": start_hour.strftime("%Y-%m-%dT%H:%M"),
            "end_hour": end_hour.strftime("%Y-%m-%dT%H:%M"),
        }

    def fetch_hourly(self, cities: Sequence[City], start_hour: datetime, end_hour: datetime) -> tuple[bytes, str]:
        """Returns (raw response body, request URL). The body is kept as bytes so it can be archived unchanged."""
        params = self.params(cities, start_hour, end_hour)
        last_error, last_status = "no attempt made", None
        for attempt in range(1, self.max_attempts + 1):
            try:
                resp = self.http.get(self.base_url, params=params)
            except httpx.TransportError as e:  # timeouts, DNS, connection resets
                last_error, last_status = f"{type(e).__name__}: {e}", None
                retry_after = None
            else:
                if resp.status_code == 200:
                    log.info("api call ok", extra={"attempt": attempt, "ratelimit_remaining":
                                                   resp.headers.get("x-ratelimit-remaining")})
                    return resp.content, str(resp.request.url)
                last_error, last_status = f"HTTP {resp.status_code}: {resp.text[:300]}", resp.status_code
                if resp.status_code != 429 and resp.status_code < 500:
                    raise ApiError(f"non-retryable {last_error}")
                retry_after = _retry_after_seconds(resp)
            if attempt == self.max_attempts:
                break
            delay = retry_after if retry_after is not None else self._backoff(attempt)
            log.warning("api call failed, retrying", extra={"attempt": attempt, "error": last_error,
                                                           "sleep_s": round(delay, 1)})
            self.sleep(delay)
        if last_status == 429:
            raise ApiThrottled(f"gave up after {self.max_attempts} attempts: {last_error}")
        raise ApiError(f"gave up after {self.max_attempts} attempts: {last_error}")

    def _backoff(self, attempt: int) -> float:
        return min(self.backoff_cap, self.backoff_base * 2 ** (attempt - 1)) * random.uniform(0.5, 1.0)


def _retry_after_seconds(resp: httpx.Response) -> float | None:
    value = resp.headers.get("retry-after")
    try:
        return min(60.0, max(0.0, float(value))) if value is not None else None
    except ValueError:
        return None
