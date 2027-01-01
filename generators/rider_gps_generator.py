"""Rider GPS simulator: riders moving around a city, one ping every --interval seconds, published to Pub/Sub.

  python generators/rider_gps_generator.py --riders 3 --seconds 60 --session-id mytest --dry-run
  python generators/rider_gps_generator.py --riders 3 --seconds 60 \
      --duplicates 5 --late 3 --too-late 2 --bad 3 --session-id t1

Event times are spread over the last --seconds (burst mode), or pings are sent in real time with --realtime.
Faults: --duplicates re-publishes pings (same event_id), --late sends pings 5 min old (within the 10-min window
lateness), --too-late sends pings 20 min old (bronze only), --bad sends invalid pings (→ rejected_records).
"""

from __future__ import annotations

import argparse
import json
import math
import os
import random
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pipelines" / "rider_gps"))
from rider_gps.events import CITIES  # noqa: E402

TOPIC = "fd-rider-gps"
CENTRES = {"Chennai": (13.0827, 80.2707), "Bengaluru": (12.9716, 77.5946), "Mumbai": (19.0760, 72.8777),
           "Delhi": (28.6139, 77.2090), "Hyderabad": (17.3850, 78.4867), "Pune": (18.5204, 73.8567),
           "Kolkata": (22.5726, 88.3639)}
ALNUM = "ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789"
BAD = [
    lambda e: e.__setitem__("city", "Gotham"),
    lambda e: e.__setitem__("lat", 51.5),
    lambda e: e.__setitem__("speed_kmh", "fast"),
    lambda e: e.__setitem__("rider_id", "rider-7"),
    lambda e: e.pop("event_time"),
]
assert set(CENTRES) == CITIES


def _iso(dt: datetime) -> str:
    return dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def build_pings(riders: int, seconds: int, interval: float, session_id: str | None, seed: int | None,
                now: datetime, duplicates: int = 0, late: int = 0, too_late: int = 0, bad: int = 0
                ) -> list[tuple[str, dict]]:
    """Returns [(label, event)] in publish order."""
    rng = random.Random(seed)
    out: list[tuple[str, dict]] = []
    steps = max(1, int(seconds / interval))
    for _ in range(riders):
        city = rng.choice(sorted(CITIES))
        lat, lon = CENTRES[city]
        lat += rng.uniform(-0.03, 0.03)
        lon += rng.uniform(-0.03, 0.03)
        heading = rng.uniform(0, 2 * math.pi)
        rider_id = f"RD{rng.randint(1, 9999):04d}"
        order_id = f"O-{rng.randint(10000, 99999)}"
        for i in range(steps):
            speed = max(0.0, min(60.0, rng.gauss(22, 6)))
            step_km = speed * interval / 3600
            heading += rng.uniform(-0.3, 0.3)
            lat += step_km / 111.0 * math.cos(heading)
            lon += step_km / (111.0 * math.cos(math.radians(lat))) * math.sin(heading)
            at = now - timedelta(seconds=(steps - 1 - i) * interval)
            event = {"event_id": "gps_" + "".join(rng.choice(ALNUM) for _ in range(16)), "rider_id": rider_id,
                     "order_id": order_id, "city": city, "lat": round(lat, 6), "lon": round(lon, 6),
                     "speed_kmh": round(speed, 1), "status": "en_route", "event_time": _iso(at)}
            if session_id:
                event["metadata"] = {"demo_session_id": session_id}
            out.append(("valid", event))
    valid = [e for _, e in out]
    for e in rng.sample(valid, min(duplicates, len(valid))):
        out.append(("duplicate", dict(e)))
    for label, count, age in (("late", late, 5), ("too_late", too_late, 20)):
        for _ in range(count):
            e = dict(rng.choice(valid))
            e["event_id"] = "gps_" + "".join(rng.choice(ALNUM) for _ in range(16))
            e["event_time"] = _iso(now - timedelta(minutes=age))
            out.append((label, e))
    for i in range(bad):
        e = dict(rng.choice(valid))
        e["event_id"] = "gps_" + "".join(rng.choice(ALNUM) for _ in range(16))
        BAD[i % len(BAD)](e)
        out.append(("bad", e))
    return out


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--riders", type=int, default=3)
    p.add_argument("--seconds", type=int, default=60)
    p.add_argument("--interval", type=float, default=2.0)
    p.add_argument("--duplicates", type=int, default=0)
    p.add_argument("--late", type=int, default=0)
    p.add_argument("--too-late", type=int, default=0)
    p.add_argument("--bad", type=int, default=0)
    p.add_argument("--session-id")
    p.add_argument("--seed", type=int)
    p.add_argument("--realtime", action="store_true", help="send each ping at its own time instead of a burst")
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args(argv)

    pings = build_pings(args.riders, args.seconds, args.interval, args.session_id, args.seed, datetime.now(UTC),
                        args.duplicates, args.late, args.too_late, args.bad)
    if args.dry_run:
        for label, e in pings:
            print(label, json.dumps(e))
        return 0

    from google.cloud import pubsub_v1

    project = os.environ["GCP_PROJECT_ID"]
    publisher = pubsub_v1.PublisherClient()
    topic = publisher.topic_path(project, TOPIC)
    futures = []
    for label, e in pings:
        if args.realtime and label == "valid":
            time.sleep(args.interval / max(1, args.riders))
        futures.append(publisher.publish(topic, json.dumps(e).encode(), event_id=str(e.get("event_id"))))
    ids = [f.result(timeout=30) for f in futures]
    counts: dict[str, int] = {}
    for label, _ in pings:
        counts[label] = counts.get(label, 0) + 1
    print(f"published {len(ids)} messages to {TOPIC}: " + ", ".join(f"{k}={v}" for k, v in counts.items()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
