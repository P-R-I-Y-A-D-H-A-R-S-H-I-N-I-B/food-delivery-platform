"""Generate sample restaurant-menu files (CSV or JSON) for the file-drop pipeline.

Plays the role of a partner who uploads menu files. `--bad-pct` injects realistic faults so the
data-quality checks can be demonstrated.

Examples:
  python generators/menus.py --restaurants 3 --items 10 --format csv --out /tmp/menus.csv
  python generators/menus.py --bad-pct 20 --format json --upload --session-id demo123
  python generators/menus.py --broken-header --upload           # whole file goes to quarantine
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import random
import sys
from datetime import UTC, datetime, timedelta

FIELDS = ["restaurant_id", "restaurant_name", "city", "item_id", "item_name", "category",
          "price_inr", "is_veg", "is_available", "updated_at"]

CITIES = ["Chennai", "Bengaluru", "Mumbai", "Delhi", "Hyderabad", "Pune", "Kolkata"]
NAME_PARTS = (["Spice", "Tandoor", "Dosa", "Biryani", "Curry", "Masala", "Chettinad", "Udupi"],
              ["House", "Kitchen", "Corner", "Express", "Junction", "Cafe", "Point"])
MENU = {
    "starter": [("Paneer Tikka", True, 220), ("Chicken 65", False, 260), ("Gobi Manchurian", True, 180),
                ("Fish Fry", False, 320), ("Veg Spring Roll", True, 150)],
    "main": [("Masala Dosa", True, 120), ("Chicken Biryani", False, 280), ("Paneer Butter Masala", True, 240),
             ("Mutton Curry", False, 380), ("Veg Thali", True, 200), ("Butter Naan", True, 60)],
    "dessert": [("Gulab Jamun", True, 90), ("Rasmalai", True, 120), ("Kulfi", True, 80)],
    "beverage": [("Filter Coffee", True, 50), ("Mango Lassi", True, 110), ("Masala Chai", True, 40)],
    "side": [("Raita", True, 50), ("Papad", True, 30), ("Salan", True, 60)],
}

# Each fault breaks exactly one rule, so the rejected_records reasons are easy to read in a demo.
FAULTS = {
    "missing_item_id": lambda r: r.update(item_id=""),
    "negative_price": lambda r: r.update(price_inr="-45"),
    "price_not_number": lambda r: r.update(price_inr="two hundred"),
    "invalid_category": lambda r: r.update(category="snacks"),
    "invalid_city": lambda r: r.update(city="Atlantis"),
    "bad_boolean": lambda r: r.update(is_veg="maybe"),
    "future_timestamp": lambda r: r.update(updated_at=(datetime.now(UTC) + timedelta(days=3)).isoformat()),
    "bad_restaurant_id": lambda r: r.update(restaurant_id="REST-1"),
}


def generate_rows(restaurants: int, items: int, bad_pct: float, seed: int | None) -> list[dict]:
    rng = random.Random(seed)
    now = datetime.now(UTC).replace(microsecond=0)
    all_items = [(cat, *item) for cat, entries in MENU.items() for item in entries]
    rows: list[dict] = []
    for _ in range(restaurants):
        rid = f"R{rng.randint(1, 9999):04d}"
        rname = f"{rng.choice(NAME_PARTS[0])} {rng.choice(NAME_PARTS[1])}"
        city = rng.choice(CITIES)
        for cat, name, veg, base_price in rng.sample(all_items, k=min(items, len(all_items))):
            rows.append({
                "restaurant_id": rid,
                "restaurant_name": rname,
                "city": city,
                "item_id": f"M{rng.randint(1, 999999):06d}",
                "item_name": name,
                "category": cat,
                "price_inr": f"{base_price * rng.uniform(0.85, 1.25):.2f}",
                "is_veg": str(veg).lower(),
                "is_available": rng.choice(["true", "true", "true", "false"]),
                "updated_at": (now - timedelta(minutes=rng.randint(0, 600))).isoformat(),
            })
    bad = int(round(len(rows) * bad_pct / 100))
    for row in rng.sample(rows, k=bad):
        FAULTS[rng.choice(list(FAULTS))](row)
    if bad and rows:  # also one exact duplicate row, to show in-file dedup
        rows.append(dict(rng.choice(rows)))
    return rows


def render(rows: list[dict], fmt: str, broken_header: bool) -> bytes:
    fields = [f for f in FIELDS if f != "price_inr"] if broken_header else FIELDS
    if fmt == "csv":
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
        return buf.getvalue().encode()
    return "\n".join(json.dumps({k: r[k] for k in fields}) for r in rows).encode() + b"\n"


def upload(data: bytes, fmt: str, session_id: str | None) -> str:
    from google.cloud import storage

    project = os.environ["GCP_PROJECT_ID"]
    bucket = f"fd-landing-{project}"
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S")
    name = f"incoming/menus/menus_{stamp}_{random.randint(1000, 9999)}.{'csv' if fmt == 'csv' else 'json'}"
    blob = storage.Client(project=project).bucket(bucket).blob(name)
    if session_id:
        blob.metadata = {"demo-session-id": session_id}
    blob.upload_from_string(data, content_type="text/csv" if fmt == "csv" else "application/x-ndjson")
    return f"gs://{bucket}/{name}"


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--restaurants", type=int, default=3)
    p.add_argument("--items", type=int, default=8, help="menu items per restaurant")
    p.add_argument("--format", choices=["csv", "json"], default="csv")
    p.add_argument("--bad-pct", type=float, default=0.0, help="percent of rows with an injected fault")
    p.add_argument("--broken-header", action="store_true", help="drop a required column (file-level failure)")
    p.add_argument("--seed", type=int, default=None)
    p.add_argument("--session-id", default=None, help="demo session id stored in object metadata")
    out = p.add_mutually_exclusive_group(required=True)
    out.add_argument("--out", help="write to a local file")
    out.add_argument("--upload", action="store_true", help="upload to the landing bucket")
    args = p.parse_args(argv)

    rows = generate_rows(args.restaurants, args.items, args.bad_pct, args.seed)
    data = render(rows, args.format, args.broken_header)
    if args.upload:
        print(upload(data, args.format, args.session_id))
    else:
        with open(args.out, "wb") as fh:
            fh.write(data)
        print(f"wrote {len(rows)} rows to {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
