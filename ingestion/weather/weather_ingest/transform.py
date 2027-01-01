"""Turn an Open-Meteo multi-location response into bronze rows + rejected rows.

Contract problems (wrong shape, wrong number of locations) raise ContractError: the whole run fails loudly.
Row problems (null or out-of-range values, duplicate hours, hours outside the window) reject only that row.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from .cities import City

# field in the API → (bronze column, min, max, integer?)
MEASURES: dict[str, tuple[str, float, float, bool]] = {
    "temperature_2m": ("temperature_c", -40.0, 60.0, False),
    "relative_humidity_2m": ("relative_humidity_pct", 0.0, 100.0, False),
    "precipitation": ("precipitation_mm", 0.0, 500.0, False),
    "rain": ("rain_mm", 0.0, 500.0, False),
    "weather_code": ("weather_code", 0.0, 99.0, True),
    "wind_speed_10m": ("wind_speed_kmh", 0.0, 400.0, False),
}
MAX_COORD_DRIFT_DEG = 0.5  # the API snaps to its grid; a bigger gap means the response is for another place


class ContractError(Exception):
    """The response does not have the shape we depend on."""


@dataclass
class RowReject:
    record_key: str
    error_code: str
    error_detail: str
    raw_record: dict[str, Any]


@dataclass
class Transformed:
    rows: list[dict[str, Any]] = field(default_factory=list)
    rejects: list[RowReject] = field(default_factory=list)
    rows_read: int = 0


def transform(body: bytes, cities: tuple[City, ...], start_hour: datetime, end_hour: datetime) -> Transformed:
    try:
        payload = json.loads(body)
    except ValueError as e:
        raise ContractError(f"response is not JSON: {e}") from e
    locations = payload if isinstance(payload, list) else [payload]  # a single location comes back as an object
    if len(locations) != len(cities):
        raise ContractError(f"expected {len(cities)} locations, got {len(locations)}")

    out = Transformed()
    for city, loc in zip(cities, locations, strict=True):
        _check_location(city, loc)
        hourly = loc["hourly"]
        times = hourly["time"]
        seen: set[datetime] = set()
        for i, time_text in enumerate(times):
            out.rows_read += 1
            raw = {"city": city.name, "time": time_text, **{k: _at(hourly.get(k), i) for k in MEASURES}}
            key = f"{city.name}|{time_text}"
            try:
                hour = datetime.strptime(time_text, "%Y-%m-%dT%H:%M").replace(tzinfo=UTC)
            except (TypeError, ValueError):
                out.rejects.append(RowReject(key, "BAD_FORMAT", f"time={time_text!r}", raw))
                continue
            if not start_hour <= hour <= end_hour:
                out.rejects.append(RowReject(key, "OUT_OF_WINDOW",
                                             f"{time_text} not in [{start_hour:%Y-%m-%dT%H:%M}, "
                                             f"{end_hour:%Y-%m-%dT%H:%M}]", raw))
                continue
            if hour in seen:
                out.rejects.append(RowReject(key, "DUPLICATE_IN_RESPONSE", f"{time_text} repeated", raw))
                continue
            seen.add(hour)
            row, error = _measures(raw)
            if error:
                out.rejects.append(RowReject(key, error[0], error[1], raw))
                continue
            out.rows.append({"city": city.name, "latitude": loc["latitude"], "longitude": loc["longitude"],
                             "observed_hour": hour.isoformat(), **row})
    return out


def _check_location(city: City, loc: Any) -> None:
    if not isinstance(loc, dict) or not isinstance(loc.get("hourly"), dict):
        raise ContractError(f"{city.name}: location has no 'hourly' object")
    hourly = loc["hourly"]
    if not isinstance(hourly.get("time"), list):
        raise ContractError(f"{city.name}: hourly.time missing")
    for name in MEASURES:
        values = hourly.get(name)
        if not isinstance(values, list) or len(values) != len(hourly["time"]):
            raise ContractError(f"{city.name}: hourly.{name} missing or length differs from hourly.time")
    try:
        drift = max(abs(loc["latitude"] - city.latitude), abs(loc["longitude"] - city.longitude))
    except (KeyError, TypeError) as e:
        raise ContractError(f"{city.name}: coordinates missing") from e
    if drift > MAX_COORD_DRIFT_DEG:
        raise ContractError(f"{city.name}: response coordinates ({loc['latitude']}, {loc['longitude']}) are "
                            f"{drift:.2f}° away; locations may be out of order")


def _at(values: Any, i: int) -> Any:
    return values[i] if isinstance(values, list) and i < len(values) else None


def _measures(raw: dict[str, Any]) -> tuple[dict[str, Any], tuple[str, str] | None]:
    row: dict[str, Any] = {}
    for api_name, (column, low, high, integer) in MEASURES.items():
        value = raw[api_name]
        if value is None:
            return row, ("MISSING_FIELD", f"{api_name} is null")
        if isinstance(value, bool) or not isinstance(value, int | float):
            return row, ("BAD_TYPE", f"{api_name}={value!r}")
        if integer and value != int(value):
            return row, ("BAD_TYPE", f"{api_name}={value!r} is not an integer")
        if not low <= value <= high:
            return row, ("OUT_OF_RANGE", f"{api_name}={value} not in [{low}, {high}]")
        row[column] = int(value) if integer else float(value)
    return row, None
