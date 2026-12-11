from datetime import UTC, datetime

import menus
import pytest
from app.parsing import FileError, parse_file
from app.validation import validate_menu_row


def _validate(data: bytes, name: str):
    now = datetime.now(UTC)
    parsed = parse_file(name, data)
    return [validate_menu_row(r.raw, now=now).is_valid for r in parsed.rows]


@pytest.mark.parametrize("fmt, name", [("csv", "x.csv"), ("json", "x.json")])
def test_clean_generated_file_passes_all_rules(fmt, name):
    rows = menus.generate_rows(restaurants=3, items=8, bad_pct=0, seed=1)
    assert all(_validate(menus.render(rows, fmt, broken_header=False), name))


def test_bad_pct_injects_rejectable_rows():
    rows = menus.generate_rows(restaurants=4, items=10, bad_pct=25, seed=7)
    results = _validate(menus.render(rows, "csv", broken_header=False), "x.csv")
    assert results.count(False) == 10  # 25% of 40 rows


def test_broken_header_fails_whole_file():
    rows = menus.generate_rows(restaurants=1, items=3, bad_pct=0, seed=1)
    with pytest.raises(FileError):
        parse_file("x.csv", menus.render(rows, "csv", broken_header=True))
