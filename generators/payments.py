"""Payment-provider simulator: sends signed payment webhooks to fd-payments-webhook.

Examples:
  python generators/payments.py --count 10 --session-id mytest                 # 10 valid events
  python generators/payments.py --count 10 --bad 3 --resend 2 --bad-signature 1 --session-id mytest
  python generators/payments.py --count 3 --dry-run                            # print, don't send

The shared secret is read from Secret Manager (fd-payments-webhook-secret) with the active gcloud account,
or from FD_WEBHOOK_SECRET.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import subprocess
import sys
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingestion" / "payments_webhook"))
from webhook_app.signature import HEADER, sign  # noqa: E402

SECRET_NAME = "fd-payments-webhook-secret"
SERVICE = "fd-payments-webhook"
TYPES = ["payment.succeeded"] * 7 + ["payment.failed"] * 2 + ["refund.created"]
METHODS = ["upi", "upi", "upi", "card", "wallet", "netbanking", "cod"]
ALNUM = "ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789"

# fault name → function that breaks a valid event in place
FAULTS = {
    "missing_amount": lambda e: e["data"].pop("amount_paise"),
    "amount_as_string": lambda e: e["data"].__setitem__("amount_paise", str(e["data"]["amount_paise"])),
    "negative_amount": lambda e: e["data"].__setitem__("amount_paise", -500),
    "bad_currency": lambda e: e["data"].__setitem__("currency", "USD"),
    "unknown_type": lambda e: e.__setitem__("event_type", "payment.exploded"),
    "bad_order_id": lambda e: e["data"].__setitem__("order_id", "ORDER#1"),
    "future_created_at": lambda e: e.__setitem__(
        "created_at", (datetime.now(UTC) + timedelta(days=2)).isoformat(timespec="seconds").replace("+00:00", "Z")),
}


def _id(rng: random.Random, prefix: str, n: int = 20) -> str:
    return prefix + "".join(rng.choice(ALNUM) for _ in range(n))


def make_event(rng: random.Random, session_id: str | None, now: datetime) -> dict:
    event_type = rng.choice(TYPES)
    amount = rng.choice([9900, 14900, 24900, 45900, 79900, 129900]) + rng.randint(0, 99) * 100
    event = {
        "event_id": _id(rng, "evt_"),
        "event_type": event_type,
        "created_at": (now - timedelta(seconds=rng.randint(0, 120))).isoformat(timespec="seconds").replace(
            "+00:00", "Z"),
        "data": {
            "payment_id": _id(rng, "pay_", 14),
            "order_id": f"O-{rng.randint(10000, 99999)}",
            "amount_paise": amount,
            "currency": "INR",
            "method": rng.choice(METHODS),
        },
    }
    if session_id:
        event["metadata"] = {"demo_session_id": session_id}
    return event


def build_batch(count: int, bad: int, resend: int, bad_signature: int, seed: int | None,
                session_id: str | None, now: datetime | None = None) -> list[tuple[str, bytes, bool]]:
    """Returns [(label, body, sign_correctly)] in send order."""
    rng = random.Random(seed)
    now = now or datetime.now(UTC)
    valid = [json.dumps(make_event(rng, session_id, now)).encode() for _ in range(count)]
    batch = [("valid", b, True) for b in valid]
    fault_names = list(FAULTS)
    for i in range(bad):
        event = make_event(rng, session_id, now)
        name = fault_names[i % len(fault_names)]
        FAULTS[name](event)
        batch.append((f"bad:{name}", json.dumps(event).encode(), True))
    for body in valid[:resend]:
        batch.append(("resend", body, True))  # identical body, new signature timestamp: a provider retry
    for _ in range(bad_signature):
        batch.append(("bad_signature", json.dumps(make_event(rng, session_id, now)).encode(), False))
    return batch


def _gcloud(*args: str) -> str:
    return subprocess.run(["gcloud", *args], check=True, capture_output=True, text=True).stdout.strip()


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--count", type=int, default=10, help="valid events")
    p.add_argument("--bad", type=int, default=0, help="signed but invalid events (DQ rejects)")
    p.add_argument("--resend", type=int, default=0, help="re-deliver N of the valid events (duplicates)")
    p.add_argument("--bad-signature", type=int, default=0, help="events signed with a wrong secret (→ 401)")
    p.add_argument("--session-id")
    p.add_argument("--seed", type=int)
    p.add_argument("--url", help="webhook URL (default: the deployed Cloud Run service)")
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args(argv)

    batch = build_batch(args.count, args.bad, args.resend, args.bad_signature, args.seed, args.session_id)
    if args.dry_run:
        for label, body, _ in batch:
            print(label, body.decode())
        return 0

    import httpx

    region = os.environ.get("GCP_REGION", "us-central1")
    url = args.url or _gcloud("run", "services", "describe", SERVICE, "--region", region,
                              "--format=value(status.url)") + "/webhooks/payments"
    secret = (os.environ.get("FD_WEBHOOK_SECRET")
              or _gcloud("secrets", "versions", "access", "latest", f"--secret={SECRET_NAME}")).encode()

    results: Counter[tuple[str, int, str]] = Counter()
    with httpx.Client(timeout=15) as client:
        for label, body, good in batch:
            key = secret if good else b"not-the-real-secret"
            headers = {HEADER: sign(key, body, int(time.time())), "content-type": "application/json"}
            resp = client.post(url, content=body, headers=headers)
            status = resp.json().get("status", "?") if resp.headers.get("content-type", "").startswith(
                "application/json") else "?"
            results[(label.split(":")[0], resp.status_code, status)] += 1
    for (label, code, status), n in sorted(results.items()):
        print(f"{label:14s} HTTP {code}  {status:9s} × {n}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
