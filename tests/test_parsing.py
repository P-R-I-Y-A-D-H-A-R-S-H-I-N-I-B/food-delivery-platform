import json

import pytest
from app.parsing import MAX_FILE_BYTES, FileError, parse_file
from app.validation import REQUIRED_FIELDS

HEADER = ",".join(REQUIRED_FIELDS)
ROW = "R0001,Spice House,Chennai,M000001,Masala Dosa,main,120,true,true,2026-12-11T10:00:00Z"


def test_csv_ok_with_excel_bom():
    data = ("﻿" + HEADER + "\n" + ROW + "\n").encode()
    parsed = parse_file("incoming/menus/a.csv", data)
    assert parsed.file_format == "csv"
    assert len(parsed.rows) == 1 and parsed.rows[0].raw["restaurant_id"] == "R0001"
    assert parsed.extra_columns == []


def test_csv_missing_required_column_fails_whole_file():
    header = HEADER.replace(",price_inr", "")
    with pytest.raises(FileError) as exc:
        parse_file("a.csv", (header + "\n").encode())
    assert exc.value.code == "SCHEMA_MISMATCH" and "price_inr" in exc.value.detail


def test_csv_extra_column_is_schema_drift_not_failure():
    data = (HEADER + ",spice_level\n" + ROW + ",hot\n").encode()
    parsed = parse_file("a.csv", data)
    assert parsed.extra_columns == ["spice_level"]
    assert parsed.rows[0].raw["spice_level"] == "hot"


def test_csv_row_with_too_many_values_is_row_error():
    data = (HEADER + "\n" + ROW + ",unexpected\n").encode()
    parsed = parse_file("a.csv", data)
    assert parsed.rows[0].raw is None and "more values" in parsed.rows[0].parse_error


@pytest.mark.parametrize("name, data, code", [
    ("a.txt", b"x", "UNSUPPORTED_FORMAT"),
    ("a.csv", b"", "EMPTY_FILE"),
    ("a.csv", (HEADER + "\n").encode(), "EMPTY_FILE"),
    ("a.csv", b"\xff\xfe\x00bad", "BAD_ENCODING"),
    ("a.json", b"[1, 2", "PARSE_ERROR"),
    ("a.csv", b"x" * (MAX_FILE_BYTES + 1), "FILE_TOO_LARGE"),
])
def test_file_level_failures(name, data, code):
    with pytest.raises(FileError) as exc:
        parse_file(name, data)
    assert exc.value.code == code


def test_ndjson_bad_line_is_row_error_others_kept():
    good = json.dumps(dict(zip(REQUIRED_FIELDS, ROW.split(","), strict=True)))
    data = f"{good}\n{{not json\n[1,2]\n{good}\n".encode()
    parsed = parse_file("a.ndjson", data)
    assert [r.raw is not None for r in parsed.rows] == [True, False, False, True]
    assert parsed.rows[2].parse_error == "row is not a JSON object"


def test_json_array_supported():
    obj = dict(zip(REQUIRED_FIELDS, ROW.split(","), strict=True))
    parsed = parse_file("a.json", json.dumps([obj, {**obj, "promo": "yes"}]).encode())
    assert len(parsed.rows) == 2 and parsed.extra_columns == ["promo"]
