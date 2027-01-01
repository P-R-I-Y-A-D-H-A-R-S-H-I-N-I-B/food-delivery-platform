"""Payment event contract. Signed-but-invalid events are recorded as rejects, not silently dropped."""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from typing import Any

EVENT_TYPES = {"payment.succeeded", "payment.failed", "refund.created"}
METHODS = {"upi", "card", "wallet", "netbanking", "cod"}
EVENT_ID_RE = re.compile(r"^evt_[A-Za-z0-9]{8,64}$")
PAYMENT_ID_RE = re.compile(r"^pay_[A-Za-z0-9]{8,64}$")
ORDER_ID_RE = re.compile(r"^O-\d{4,10}$")
SESSION_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
MAX_AMOUNT_PAISE = 10_000_000  # ₹1,00,000
FUTURE_TOLERANCE = timedelta(minutes=5)


def validate(event: Any, now: datetime) -> list[tuple[str, str]]:
    """Returns [(error_code, detail)], empty when the event is valid."""
    if not isinstance(event, dict):
        return [("BAD_TYPE", "body is not a JSON object")]
    errors: list[tuple[str, str]] = []
    data = event.get("data")
    if not isinstance(data, dict):
        return [("MISSING_FIELD", "data object missing")]

    def check(value, name, pattern=None, allowed=None):
        if value is None or value == "":
            errors.append(("MISSING_FIELD", f"{name} missing"))
        elif not isinstance(value, str):
            errors.append(("BAD_TYPE", f"{name} must be a string"))
        elif pattern is not None and not pattern.match(value):
            errors.append(("BAD_FORMAT", f"{name}={value[:80]!r}"))
        elif allowed is not None and value not in allowed:
            errors.append(("INVALID_ENUM", f"{name}={value[:80]!r}"))

    check(event.get("event_id"), "event_id", EVENT_ID_RE)
    check(event.get("event_type"), "event_type", allowed=EVENT_TYPES)
    check(data.get("payment_id"), "data.payment_id", PAYMENT_ID_RE)
    check(data.get("order_id"), "data.order_id", ORDER_ID_RE)
    check(data.get("currency"), "data.currency", allowed={"INR"})
    check(data.get("method"), "data.method", allowed=METHODS)

    amount = data.get("amount_paise")
    if amount is None:
        errors.append(("MISSING_FIELD", "data.amount_paise missing"))
    elif isinstance(amount, bool) or not isinstance(amount, int):
        errors.append(("BAD_TYPE", f"data.amount_paise={amount!r} must be an integer (paise)"))
    elif not 1 <= amount <= MAX_AMOUNT_PAISE:
        errors.append(("OUT_OF_RANGE", f"data.amount_paise={amount} not in [1, {MAX_AMOUNT_PAISE}]"))

    created = event.get("created_at")
    if not isinstance(created, str) or not created:
        errors.append(("MISSING_FIELD", "created_at missing"))
    else:
        try:
            ts = datetime.fromisoformat(created.replace("Z", "+00:00"))
            if ts.tzinfo is None:
                raise ValueError("no timezone")
            if ts.astimezone(UTC) > now + FUTURE_TOLERANCE:
                errors.append(("FUTURE_TIMESTAMP", f"created_at={created}"))
        except ValueError:
            errors.append(("BAD_FORMAT", f"created_at={created[:40]!r} (ISO 8601 with timezone required)"))

    session = (event.get("metadata") or {}).get("demo_session_id") if isinstance(event.get("metadata"), dict) else None
    if session is not None and (not isinstance(session, str) or not SESSION_ID_RE.match(session)):
        errors.append(("BAD_FORMAT", "metadata.demo_session_id"))
    return errors


def envelope(event: dict, raw_body: bytes) -> dict:
    """Row published to Pub/Sub; field names match fd_bronze.payments_raw (BigQuery subscription)."""
    data = event["data"]
    return {
        "event_id": event["event_id"],
        "event_type": event["event_type"],
        "demo_session_id": (event.get("metadata") or {}).get("demo_session_id"),
        "created_at": event["created_at"],
        "payment_id": data["payment_id"],
        "order_id": data["order_id"],
        "amount_paise": data["amount_paise"],
        "currency": data["currency"],
        "method": data["method"],
        "payload": raw_body.decode("utf-8"),
    }
