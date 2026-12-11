"""Row-level data-quality rules for restaurant menu records.

Pure functions only (no GCP calls), so every rule is unit-tested.
A row either becomes a typed record for bronze, or is rejected with an error code.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation

REQUIRED_FIELDS = (
    "restaurant_id",
    "restaurant_name",
    "city",
    "item_id",
    "item_name",
    "category",
    "price_inr",
    "is_veg",
    "is_available",
    "updated_at",
)

ALLOWED_CITIES = {"Chennai", "Bengaluru", "Mumbai", "Delhi", "Hyderabad", "Pune", "Kolkata"}
ALLOWED_CATEGORIES = {"starter", "main", "dessert", "beverage", "side"}

RESTAURANT_ID_RE = re.compile(r"^R\d{4}$")
ITEM_ID_RE = re.compile(r"^M\d{6}$")

MIN_PRICE = Decimal("1")
MAX_PRICE = Decimal("5000")
MAX_TEXT_LEN = 200
# Clock skew allowed between the partner's system and ours before a timestamp counts as "in the future".
FUTURE_TOLERANCE = timedelta(minutes=5)

_TRUE = {"true", "t", "yes", "y", "1"}
_FALSE = {"false", "f", "no", "n", "0"}


@dataclass(frozen=True)
class RowError:
    code: str
    detail: str


@dataclass
class RowResult:
    record: dict | None  # typed record when valid
    errors: list[RowError] = field(default_factory=list)

    @property
    def is_valid(self) -> bool:
        return not self.errors


def _text(raw: dict, name: str) -> str:
    value = raw.get(name)
    if value is None:
        return ""
    return str(value).strip()


def parse_bool(value) -> bool | None:
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in _TRUE:
        return True
    if text in _FALSE:
        return False
    return None


def parse_timestamp(value) -> datetime | None:
    text = str(value).strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    # Naive timestamps are treated as UTC (documented contract for partner files).
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def validate_menu_row(raw: dict, now: datetime | None = None) -> RowResult:
    """Validate one menu row and return a typed record or the list of rule violations."""
    now = now or datetime.now(UTC)
    errors: list[RowError] = []

    missing = [f for f in REQUIRED_FIELDS if _text(raw, f) == "" and not isinstance(raw.get(f), bool)]
    for name in missing:
        errors.append(RowError("MISSING_FIELD", f"{name} is required"))

    restaurant_id = _text(raw, "restaurant_id")
    if restaurant_id and not RESTAURANT_ID_RE.match(restaurant_id):
        errors.append(RowError("BAD_FORMAT", f"restaurant_id '{restaurant_id}' must match R####"))

    item_id = _text(raw, "item_id")
    if item_id and not ITEM_ID_RE.match(item_id):
        errors.append(RowError("BAD_FORMAT", f"item_id '{item_id}' must match M######"))

    for name in ("restaurant_name", "item_name"):
        if len(_text(raw, name)) > MAX_TEXT_LEN:
            errors.append(RowError("OUT_OF_RANGE", f"{name} longer than {MAX_TEXT_LEN} characters"))

    city = _text(raw, "city")
    if city and city not in ALLOWED_CITIES:
        errors.append(RowError("INVALID_ENUM", f"city '{city}' not in allowed list"))

    category = _text(raw, "category").lower()
    if category and category not in ALLOWED_CATEGORIES:
        errors.append(RowError("INVALID_ENUM", f"category '{category}' not in {sorted(ALLOWED_CATEGORIES)}"))

    price = None
    price_text = _text(raw, "price_inr")
    if price_text:
        try:
            price = Decimal(price_text)
            if not price.is_finite():
                raise InvalidOperation
        except InvalidOperation:
            errors.append(RowError("BAD_TYPE", f"price_inr '{price_text}' is not a number"))
            price = None
        if price is not None and not (MIN_PRICE <= price <= MAX_PRICE):
            errors.append(RowError("OUT_OF_RANGE", f"price_inr {price} outside {MIN_PRICE}-{MAX_PRICE}"))

    bools = {}
    for name in ("is_veg", "is_available"):
        if name in missing:
            continue
        parsed = parse_bool(raw.get(name))
        if parsed is None:
            errors.append(RowError("BAD_TYPE", f"{name} '{raw.get(name)}' is not a boolean"))
        bools[name] = parsed

    updated_at = None
    ts_text = _text(raw, "updated_at")
    if ts_text:
        updated_at = parse_timestamp(ts_text)
        if updated_at is None:
            errors.append(RowError("BAD_TYPE", f"updated_at '{ts_text}' is not an ISO-8601 timestamp"))
        elif updated_at > now + FUTURE_TOLERANCE:
            errors.append(RowError("FUTURE_TIMESTAMP", f"updated_at {updated_at.isoformat()} is in the future"))

    if errors:
        return RowResult(record=None, errors=errors)

    record = {
        "restaurant_id": restaurant_id,
        "restaurant_name": _text(raw, "restaurant_name"),
        "city": city,
        "item_id": item_id,
        "item_name": _text(raw, "item_name"),
        "category": category,
        "price_inr": str(price.quantize(Decimal("0.01"))),
        "is_veg": bools["is_veg"],
        "is_available": bools["is_available"],
        "updated_at": updated_at.isoformat(),
    }
    return RowResult(record=record)


def dedup_key(record: dict) -> tuple:
    """Two rows with the same item and the same updated_at are the same fact."""
    return (record["restaurant_id"], record["item_id"], record["updated_at"])
