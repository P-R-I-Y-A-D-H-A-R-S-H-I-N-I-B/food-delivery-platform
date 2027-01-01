"""Rider GPS ping contract: parse + validate one Pub/Sub message. Plain Python (no Beam) so it is easy to test.

A valid ping becomes a bronze row. Anything else becomes a reject row for fd_ops.rejected_records:
nothing is dropped silently.
"""

from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

PIPELINE = "stream.rider_gps"
CITIES = {"Chennai", "Bengaluru", "Mumbai", "Delhi", "Hyderabad", "Pune", "Kolkata"}
STATUSES = {"idle", "to_restaurant", "picked_up", "en_route", "delivered"}
EVENT_ID_RE = re.compile(r"^gps_[A-Za-z0-9]{8,64}$")
RIDER_ID_RE = re.compile(r"^RD\d{4}$")
ORDER_ID_RE = re.compile(r"^O-\d{4,10}$")
SESSION_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
INDIA_LAT = (6.0, 37.0)
INDIA_LON = (68.0, 98.0)
MAX_SPEED_KMH = 120.0
FUTURE_TOLERANCE_S = 120  # device clocks drift a little
MAX_AGE_S = 24 * 3600  # older pings are refused: they cannot be placed in any open window
ALLOWED_LATENESS_S = 600  # silver windows accept pings up to 10 min late; later ones stay in bronze only


@dataclass
class Parsed:
    row: dict[str, Any] | None  # bronze row when valid
    event_time: float | None  # unix seconds, the element timestamp for windowing
    reject: dict[str, Any] | None  # fd_ops.rejected_records row when invalid


def parse(data: bytes, publish_time: float, source_ref: str, job_name: str | None = None) -> Parsed:
    published = datetime.fromtimestamp(publish_time, UTC)
    try:
        event = json.loads(data)
    except (ValueError, UnicodeDecodeError):
        return _reject(data, None, None, "PARSE_ERROR", "message is not JSON", published, source_ref, job_name)
    if not isinstance(event, dict):
        return _reject(data, None, None, "BAD_TYPE", "message is not a JSON object", published, source_ref, job_name)

    session = event.get("metadata", {}).get("demo_session_id") if isinstance(event.get("metadata"), dict) else None
    event_id = event.get("event_id") if isinstance(event.get("event_id"), str) else None
    errors = _validate(event, session)
    event_ts: datetime | None = None
    if not errors:
        event_ts = _parse_time(event["event_time"])
        if event_ts is None:
            errors.append(("BAD_FORMAT", f"event_time={str(event['event_time'])[:40]!r} (ISO 8601 with timezone)"))
        else:
            lag = (published - event_ts).total_seconds()
            if lag < -FUTURE_TOLERANCE_S:
                errors.append(("FUTURE_TIMESTAMP", f"event_time is {-lag:.0f}s after publish time"))
            elif lag > MAX_AGE_S:
                errors.append(("TOO_OLD", f"event_time is {lag / 3600:.1f}h before publish time"))
    if errors:
        code, _ = errors[0]
        detail = "; ".join(f"{c}: {m}" for c, m in errors)
        return _reject(data, event_id, session, code, detail, published, source_ref, job_name)

    lag = (published - event_ts).total_seconds()
    row = {
        "event_id": event_id,
        "rider_id": event["rider_id"],
        "order_id": event.get("order_id"),
        "city": event["city"],
        "lat": float(event["lat"]),
        "lon": float(event["lon"]),
        "speed_kmh": float(event["speed_kmh"]),
        "status": event["status"],
        "event_time": event_ts.isoformat(),
        "publish_time": published.isoformat(),
        "lag_seconds": round(lag, 3),
        "late_beyond_window": lag > ALLOWED_LATENESS_S,
        "demo_session_id": session,
    }
    return Parsed(row=row, event_time=event_ts.timestamp(), reject=None)


def _validate(e: dict, session: Any) -> list[tuple[str, str]]:
    errors: list[tuple[str, str]] = []

    def text(name, pattern=None, allowed=None, required=True):
        value = e.get(name)
        if value is None or value == "":
            if required:
                errors.append(("MISSING_FIELD", f"{name} missing"))
        elif not isinstance(value, str):
            errors.append(("BAD_TYPE", f"{name} must be a string"))
        elif pattern is not None and not pattern.match(value):
            errors.append(("BAD_FORMAT", f"{name}={value[:60]!r}"))
        elif allowed is not None and value not in allowed:
            errors.append(("INVALID_ENUM", f"{name}={value[:60]!r}"))

    def number(name, low, high):
        value = e.get(name)
        if value is None:
            errors.append(("MISSING_FIELD", f"{name} missing"))
        elif isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(value):
            errors.append(("BAD_TYPE", f"{name}={value!r} must be a number"))
        elif not low <= value <= high:
            errors.append(("OUT_OF_RANGE", f"{name}={value} not in [{low}, {high}]"))

    text("event_id", EVENT_ID_RE)
    text("rider_id", RIDER_ID_RE)
    text("order_id", ORDER_ID_RE, required=False)
    text("city", allowed=CITIES)
    text("status", allowed=STATUSES)
    number("lat", *INDIA_LAT)
    number("lon", *INDIA_LON)
    number("speed_kmh", 0.0, MAX_SPEED_KMH)
    if not isinstance(e.get("event_time"), str) or not e.get("event_time"):
        errors.append(("MISSING_FIELD", "event_time missing"))
    if session is not None and (not isinstance(session, str) or not SESSION_ID_RE.match(session)):
        errors.append(("BAD_FORMAT", "metadata.demo_session_id"))
    return errors


def _parse_time(value: str) -> datetime | None:
    try:
        ts = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return ts.astimezone(UTC) if ts.tzinfo else None


def _reject(data, event_id, session, code, detail, published, source_ref, job_name) -> Parsed:
    raw = data.decode("utf-8", errors="replace") if isinstance(data, bytes) else str(data)
    return Parsed(row=None, event_time=None, reject={
        "rejected_at": published.isoformat(),
        "run_id": job_name,
        "demo_session_id": session if isinstance(session, str) and SESSION_ID_RE.match(session) else None,
        "pipeline": PIPELINE,
        "source_ref": source_ref,
        "record_key": event_id[:100] if event_id else None,
        "error_code": code,
        "error_detail": detail[:1000],
        "raw_record": raw[:10000],
    })


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0088
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))
