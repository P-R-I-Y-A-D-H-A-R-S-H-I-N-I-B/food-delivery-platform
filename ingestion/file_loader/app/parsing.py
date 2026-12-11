"""File-level parsing and checks: format, encoding, size, header.

A FileError rejects the WHOLE file (it goes to quarantine). Row-level problems are handled in validation.py.
"""

from __future__ import annotations

import csv
import io
import json
from dataclasses import dataclass

from .validation import REQUIRED_FIELDS

MAX_FILE_BYTES = 10 * 1024 * 1024
MAX_ROWS = 50_000
SUPPORTED_EXTENSIONS = (".csv", ".json", ".ndjson", ".jsonl")


class FileError(Exception):
    """The file as a whole cannot be processed."""

    def __init__(self, code: str, detail: str):
        super().__init__(f"{code}: {detail}")
        self.code = code
        self.detail = detail


@dataclass
class ParsedRow:
    row_number: int  # 1-based data row number (header excluded), for traceability
    raw: dict | None  # None when the row itself could not be parsed
    raw_text: str  # original text of the row, kept for rejected_records
    parse_error: str | None = None


@dataclass
class ParsedFile:
    file_format: str  # csv | json
    rows: list[ParsedRow]
    extra_columns: list[str]  # columns not in the contract (schema drift); kept, not dropped


def detect_format(object_name: str) -> str:
    lower = object_name.lower()
    if lower.endswith(".csv"):
        return "csv"
    if lower.endswith((".json", ".ndjson", ".jsonl")):
        return "json"
    raise FileError("UNSUPPORTED_FORMAT", f"extension must be one of {SUPPORTED_EXTENSIONS}")


def _decode(data: bytes) -> str:
    try:
        return data.decode("utf-8-sig")  # strips a BOM written by Excel
    except UnicodeDecodeError as exc:
        raise FileError("BAD_ENCODING", f"file is not valid UTF-8 ({exc.reason} at byte {exc.start})") from exc


def _parse_csv(text: str) -> ParsedFile:
    reader = csv.DictReader(io.StringIO(text, newline=""))
    header = [h.strip() for h in (reader.fieldnames or [])]
    if not header:
        raise FileError("EMPTY_FILE", "file has no header row")
    if len(set(header)) != len(header):
        raise FileError("SCHEMA_MISMATCH", "header contains duplicate column names")
    missing = [c for c in REQUIRED_FIELDS if c not in header]
    if missing:
        raise FileError("SCHEMA_MISMATCH", f"missing required columns: {missing}")
    reader.fieldnames = header

    rows: list[ParsedRow] = []
    for i, row in enumerate(reader, start=1):
        if i > MAX_ROWS:
            raise FileError("TOO_MANY_ROWS", f"more than {MAX_ROWS} rows")
        raw_text = json.dumps(row, default=str)
        if None in row:  # more values than header columns
            rows.append(ParsedRow(i, None, raw_text, "row has more values than header columns"))
            continue
        rows.append(ParsedRow(i, row, raw_text))
    if not rows:
        raise FileError("EMPTY_FILE", "file has a header but no data rows")
    extra = [c for c in header if c not in REQUIRED_FIELDS]
    return ParsedFile("csv", rows, extra)


def _parse_json(text: str) -> ParsedFile:
    stripped = text.strip()
    if not stripped:
        raise FileError("EMPTY_FILE", "file is empty")

    if stripped.startswith("["):  # JSON array
        try:
            items = json.loads(stripped)
        except json.JSONDecodeError as exc:
            raise FileError("PARSE_ERROR", f"invalid JSON array: {exc.msg} (line {exc.lineno})") from exc
        lines = [(i, json.dumps(item), item, None) for i, item in enumerate(items, start=1)]
    else:  # newline-delimited JSON
        lines = []
        for i, line in enumerate((ln for ln in stripped.splitlines() if ln.strip()), start=1):
            try:
                lines.append((i, line, json.loads(line), None))
            except json.JSONDecodeError as exc:
                lines.append((i, line, None, f"invalid JSON: {exc.msg}"))

    if len(lines) > MAX_ROWS:
        raise FileError("TOO_MANY_ROWS", f"more than {MAX_ROWS} rows")

    rows: list[ParsedRow] = []
    extra: set[str] = set()
    for i, raw_text, obj, err in lines:
        if err is None and not isinstance(obj, dict):
            err = "row is not a JSON object"
        if err:
            rows.append(ParsedRow(i, None, raw_text, err))
            continue
        extra.update(k for k in obj if k not in REQUIRED_FIELDS)
        rows.append(ParsedRow(i, obj, raw_text))
    if not rows:
        raise FileError("EMPTY_FILE", "file has no records")
    return ParsedFile("json", rows, sorted(extra))


def parse_file(object_name: str, data: bytes) -> ParsedFile:
    if len(data) > MAX_FILE_BYTES:
        raise FileError("FILE_TOO_LARGE", f"{len(data)} bytes > limit {MAX_FILE_BYTES}")
    file_format = detect_format(object_name)
    text = _decode(data)
    return _parse_csv(text) if file_format == "csv" else _parse_json(text)
