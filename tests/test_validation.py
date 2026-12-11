from datetime import UTC, datetime, timedelta

import pytest
from app.validation import validate_menu_row

NOW = datetime(2026, 12, 11, 12, 0, tzinfo=UTC)


def good_row(**overrides):
    row = {
        "restaurant_id": "R0042", "restaurant_name": "Dosa Corner", "city": "Chennai",
        "item_id": "M000123", "item_name": "Masala Dosa", "category": "main", "price_inr": "120.5",
        "is_veg": "true", "is_available": "1", "updated_at": "2026-12-11T10:00:00+05:30",
    }
    row.update(overrides)
    return row


def codes(result):
    return [e.code for e in result.errors]


def test_valid_row_is_typed_and_normalized():
    result = validate_menu_row(good_row(category="MAIN"), now=NOW)
    assert result.is_valid
    rec = result.record
    assert rec["price_inr"] == "120.50"
    assert rec["is_veg"] is True and rec["is_available"] is True
    assert rec["category"] == "main"
    assert rec["updated_at"] == "2026-12-11T04:30:00+00:00"  # converted to UTC


@pytest.mark.parametrize("overrides, expected", [
    ({"item_id": ""}, "MISSING_FIELD"),
    ({"restaurant_id": None}, "MISSING_FIELD"),
    ({"restaurant_id": "REST-1"}, "BAD_FORMAT"),
    ({"item_id": "123"}, "BAD_FORMAT"),
    ({"city": "Atlantis"}, "INVALID_ENUM"),
    ({"category": "snacks"}, "INVALID_ENUM"),
    ({"price_inr": "two hundred"}, "BAD_TYPE"),
    ({"price_inr": "NaN"}, "BAD_TYPE"),
    ({"price_inr": "-45"}, "OUT_OF_RANGE"),
    ({"price_inr": "5000.01"}, "OUT_OF_RANGE"),
    ({"is_veg": "maybe"}, "BAD_TYPE"),
    ({"updated_at": "yesterday"}, "BAD_TYPE"),
    ({"updated_at": "2026-12-14T00:00:00Z"}, "FUTURE_TIMESTAMP"),
    ({"item_name": "x" * 201}, "OUT_OF_RANGE"),
])
def test_each_rule_rejects(overrides, expected):
    result = validate_menu_row(good_row(**overrides), now=NOW)
    assert not result.is_valid
    assert expected in codes(result)


def test_all_violations_are_reported_not_just_the_first():
    result = validate_menu_row(good_row(city="Atlantis", price_inr="-1", is_veg="maybe"), now=NOW)
    assert set(codes(result)) == {"INVALID_ENUM", "OUT_OF_RANGE", "BAD_TYPE"}


def test_small_clock_skew_is_tolerated():
    skewed = (NOW + timedelta(minutes=3)).isoformat()
    assert validate_menu_row(good_row(updated_at=skewed), now=NOW).is_valid


def test_naive_timestamp_is_treated_as_utc():
    result = validate_menu_row(good_row(updated_at="2026-12-11T09:00:00"), now=NOW)
    assert result.record["updated_at"] == "2026-12-11T09:00:00+00:00"


def test_json_native_booleans_accepted():
    result = validate_menu_row(good_row(is_veg=False, is_available=True), now=NOW)
    assert result.is_valid and result.record["is_veg"] is False
