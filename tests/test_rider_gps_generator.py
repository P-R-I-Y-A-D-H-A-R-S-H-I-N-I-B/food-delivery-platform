"""GPS generator output must match the pipeline's contract (plain Python, runs without Beam)."""

from __future__ import annotations

import json
from collections import Counter
from datetime import UTC, datetime, timedelta

from rider_gps.events import parse
from rider_gps_generator import build_pings

NOW = datetime(2027, 1, 1, 12, 0, tzinfo=UTC)


def test_generator_labels_match_pipeline_outcomes():
    pings = build_pings(riders=3, seconds=60, interval=2, session_id="g1", seed=7, now=NOW,
                        duplicates=4, late=2, too_late=2, bad=5)
    labels = Counter(label for label, _ in pings)
    assert labels == {"valid": 90, "duplicate": 4, "late": 2, "too_late": 2, "bad": 5}
    publish_ts = (NOW + timedelta(seconds=1)).timestamp()
    for label, event in pings:
        p = parse(json.dumps(event).encode(), publish_ts, "test")
        if label == "bad":
            assert p.reject is not None, event
        else:
            assert p.reject is None, (label, p.reject)
            assert p.row["late_beyond_window"] is (label == "too_late")


def test_riders_move_a_plausible_distance():
    pings = build_pings(riders=1, seconds=60, interval=2, session_id=None, seed=1, now=NOW)
    first, last = pings[0][1], pings[-1][1]
    moved = abs(first["lat"] - last["lat"]) + abs(first["lon"] - last["lon"])
    assert 0 < moved < 0.02  # < ~2 km in a minute
