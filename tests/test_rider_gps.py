"""Rider GPS stream: validation, dedup, 1-min event-time windows, late data (TestStream on the DirectRunner).

Skipped where apache-beam is not installed (it has its own CI job / venv).
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest

beam = pytest.importorskip("apache_beam")

from apache_beam.io.gcp.pubsub import PubsubMessage  # noqa: E402
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions  # noqa: E402
from apache_beam.testing.test_pipeline import TestPipeline  # noqa: E402
from apache_beam.testing.test_stream import TestStream  # noqa: E402
from apache_beam.testing.util import assert_that, equal_to  # noqa: E402
from apache_beam.transforms.window import TimestampedValue  # noqa: E402
from rider_gps.events import haversine_km, parse  # noqa: E402
from rider_gps.pipeline import MinuteStats, transform  # noqa: E402

T0 = datetime(2027, 1, 1, 12, 0, tzinfo=UTC)


def ts(dt: datetime) -> float:
    return dt.timestamp()


def ping(event_id="gps_AAAA00001", rider="RD0001", at=T0, lat=13.0800, lon=80.2700, speed=20.0, session="s1", **over):
    e = {"event_id": event_id, "rider_id": rider, "order_id": "O-10231", "city": "Chennai", "lat": lat, "lon": lon,
         "speed_kmh": speed, "status": "en_route", "event_time": at.isoformat().replace("+00:00", "Z"),
         "metadata": {"demo_session_id": session}}
    e.update(over)
    return json.dumps(e).encode()


def msg(data: bytes, published: datetime):
    return TimestampedValue(PubsubMessage(data, {}), ts(published))


def run_stream(stream):
    options = PipelineOptions()
    options.view_as(StandardOptions).streaming = True
    return TestPipeline(options=options), stream


def silver_view(row):
    return (row["rider_id"], row["window_start"][11:19], row["pings"], row["pane_timing"])


# ---------------------------------------------------------------- plain-python contract


def test_parse_valid_ping_keeps_device_time_and_lag():
    p = parse(ping(at=T0), ts(T0 + timedelta(seconds=3)), "pubsub:test")
    assert p.reject is None and p.event_time == ts(T0)
    assert p.row["lag_seconds"] == 3.0 and p.row["late_beyond_window"] is False
    assert p.row["demo_session_id"] == "s1"


@pytest.mark.parametrize("data,code", [
    (b"not json", "PARSE_ERROR"),
    (b"[1,2]", "BAD_TYPE"),
    (ping(rider="rider-1"), "BAD_FORMAT"),
    (ping(city="Gotham"), "INVALID_ENUM"),
    (ping(lat=51.5), "OUT_OF_RANGE"),  # London: outside India
    (ping(speed=400), "OUT_OF_RANGE"),
    (ping(speed="fast"), "BAD_TYPE"),
    (ping(event_time="yesterday"), "BAD_FORMAT"),
    (ping(at=T0 + timedelta(minutes=10)), "FUTURE_TIMESTAMP"),
    (ping(at=T0 - timedelta(days=2)), "TOO_OLD"),
])
def test_parse_rejects_with_reason(data, code):
    p = parse(data, ts(T0), "pubsub:test", "job-1")
    assert p.row is None and p.reject["error_code"] == code
    assert p.reject["pipeline"] == "stream.rider_gps" and p.reject["run_id"] == "job-1"


def test_minute_stats_orders_points_before_measuring_distance():
    fn = MinuteStats()
    rows = [{"event_time": f"2027-01-01T12:00:{s:02d}+00:00", "lat": 13.08 + s * 0.0001, "lon": 80.27,
             "speed_kmh": 10.0 + s, "status": "en_route", "city": "Chennai"} for s in (40, 0, 20)]  # out of order
    acc = fn.create_accumulator()
    for r in rows:
        acc = fn.add_input(acc, r)
    out = fn.extract_output(acc)
    expected = haversine_km(13.08, 80.27, 13.084, 80.27)  # 0 → 20 → 40 along the same line
    assert out["pings"] == 3 and abs(out["distance_km"] - round(expected, 4)) < 1e-4
    assert out["last_ping_at"].endswith("12:00:40+00:00") and out["avg_speed_kmh"] == 30.0


# ---------------------------------------------------------------- streaming behaviour


def test_on_time_window_dedup_and_rejects():
    stream = (TestStream()
              .advance_watermark_to(ts(T0))
              .add_elements([
                  msg(ping("gps_AAAA00001", at=T0 + timedelta(seconds=5)), T0 + timedelta(seconds=6)),
                  msg(ping("gps_AAAA00002", at=T0 + timedelta(seconds=25), lat=13.0810), T0 + timedelta(seconds=26)),
                  msg(ping("gps_AAAA00002", at=T0 + timedelta(seconds=25), lat=13.0810), T0 + timedelta(seconds=40)),
                  msg(ping("gps_BBBB00001", rider="RD0002", at=T0 + timedelta(seconds=10)), T0 + timedelta(seconds=11)),
                  msg(b"garbage", T0 + timedelta(seconds=30)),
                  msg(ping("gps_CCCC00001", city="Gotham"), T0 + timedelta(seconds=31)),
              ])
              .advance_watermark_to(ts(T0 + timedelta(minutes=2)))
              .advance_watermark_to_infinity())
    p, stream = run_stream(stream)
    with p:
        outs = transform(p | stream, "pubsub:test")
        assert_that(outs["bronze"] | "bronze ids" >> beam.Map(lambda r: r["event_id"]),
                    equal_to(["gps_AAAA00001", "gps_AAAA00002", "gps_BBBB00001"]), label="bronze deduplicated")
        assert_that(outs["silver"] | beam.Map(silver_view),
                    equal_to([("RD0001", "12:00:00", 2, "ON_TIME"), ("RD0002", "12:00:00", 1, "ON_TIME")]),
                    label="silver one row per rider-minute")
        assert_that(outs["rejects"] | beam.Map(lambda r: r["error_code"]),
                    equal_to(["PARSE_ERROR", "INVALID_ENUM"]), label="rejects recorded")


def test_late_ping_updates_window_and_too_late_ping_stays_in_bronze_only():
    stream = (TestStream()
              .advance_watermark_to(ts(T0))
              .add_elements([msg(ping("gps_AAAA00001", at=T0 + timedelta(seconds=30)), T0 + timedelta(seconds=31))])
              .advance_watermark_to(ts(T0 + timedelta(minutes=2)))  # 12:00 window fires ON_TIME with 1 ping
              .advance_watermark_to(ts(T0 + timedelta(minutes=5)))  # well past the window, inside 10 min lateness
              # phone was offline: 12:00:40 ping arrives at 12:05:30 → within 10 min lateness → LATE pane, 2 pings
              .add_elements([msg(ping("gps_AAAA00002", at=T0 + timedelta(seconds=40)),
                                 T0 + timedelta(minutes=5, seconds=30))])
              .advance_watermark_to(ts(T0 + timedelta(minutes=20)))
              # 12:00:50 ping arrives at 12:20 → window closed for good (12:01 + 10 min) → bronze only
              .add_elements([msg(ping("gps_AAAA00003", at=T0 + timedelta(seconds=50)), T0 + timedelta(minutes=20))])
              .advance_watermark_to_infinity())
    p, stream = run_stream(stream)
    with p:
        outs = transform(p | stream, "pubsub:test")
        assert_that(outs["silver"] | beam.Map(silver_view),
                    equal_to([("RD0001", "12:00:00", 1, "ON_TIME"), ("RD0001", "12:00:00", 2, "LATE")]),
                    label="late pane accumulates")
        assert_that(outs["bronze"] | beam.Map(lambda r: (r["event_id"], r["late_beyond_window"])),
                    equal_to([("gps_AAAA00001", False), ("gps_AAAA00002", False), ("gps_AAAA00003", True)]),
                    label="bronze keeps every ping, flags the too-late one")


def test_sessions_never_share_a_window_row():
    stream = (TestStream()
              .advance_watermark_to(ts(T0))
              .add_elements([msg(ping("gps_AAAA00001", session="alice"), T0 + timedelta(seconds=1)),
                             msg(ping("gps_AAAA00002", session="bob"), T0 + timedelta(seconds=1))])
              .advance_watermark_to_infinity())
    p, stream = run_stream(stream)
    with p:
        outs = transform(p | stream, "pubsub:test")
        assert_that(outs["silver"] | beam.Map(lambda r: (r["demo_session_id"], r["pings"])),
                    equal_to([("alice", 1), ("bob", 1)]))
