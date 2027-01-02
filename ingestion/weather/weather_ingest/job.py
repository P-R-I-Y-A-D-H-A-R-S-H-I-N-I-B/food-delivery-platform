"""One weather pull: work out the window → fetch → archive raw → validate → load bronze/rejects → run log.

Incremental load ("watermark"):
  The last hour already loaded is MAX(window_end) of successful runs in fd_ops.load_run_log.
  Each run loads the hours after it, up to the last complete hour. If runs were missed, the next run
  catches up (up to max_backfill_hours; anything older is skipped with a WARNING and noted in the run log).

Idempotency (Cloud Run retries the job; Scheduler may fire twice):
  run_id is derived from the window, and every BigQuery load job_id from run_id. A retry of the same
  window hits 409 Conflict and reuses the earlier load instead of appending the rows again.
  The watermark only moves when the SUCCESS/PARTIAL run-log row is written, and that happens after the
  bronze load, so a crash in between makes the retry redo the same window (and reuse the same load job).
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

from google.api_core.exceptions import Conflict, GoogleAPICallError, PreconditionFailed
from google.cloud import bigquery

from .cities import CITIES, City
from .client import DEFAULT_URL, ApiError, ApiThrottled, OpenMeteoClient
from .transform import ContractError, transform

log = logging.getLogger("weather")

PIPELINE = "api_pull.weather"
RUN_ID_NAMESPACE = uuid.UUID("0b8e3f7a-52c4-4d6e-b1a9-7c2d5e8f9a30")
HOUR = timedelta(hours=1)
LABELS = {"project": "food-delivery-platform", "pipeline": "weather", "service": "weather-ingest"}


def floor_hour(ts: datetime) -> datetime:
    return ts.astimezone(UTC).replace(minute=0, second=0, microsecond=0)


def _parse_hour(value: str) -> datetime:
    ts = datetime.fromisoformat(value.replace("Z", "+00:00"))
    ts = ts.replace(tzinfo=UTC) if ts.tzinfo is None else ts.astimezone(UTC)
    if ts != floor_hour(ts):
        raise ValueError(f"{value!r} is not on the hour")
    return ts


@dataclass(frozen=True)
class Config:
    project_id: str
    archive_bucket: str
    api_url: str = DEFAULT_URL
    bq_location: str = "us-central1"  # BigQuery jobs are regional: get_job must name the location
    bronze_table: str = "fd_bronze.weather_raw"
    run_log_table: str = "fd_ops.load_run_log"
    rejected_table: str = "fd_ops.rejected_records"
    bootstrap_hours: int = 168  # first run ever: load the last 7 days
    max_backfill_hours: int = 168  # never fetch more than 7 days in one run
    triggered_by: str = "scheduler"
    window_start: datetime | None = None  # manual backfill: both set, inclusive hours (UTC)
    window_end: datetime | None = None

    @classmethod
    def from_env(cls) -> Config:
        start, end = os.environ.get("WINDOW_START"), os.environ.get("WINDOW_END")
        if bool(start) != bool(end):
            raise ValueError("set both WINDOW_START and WINDOW_END for a backfill, or neither")
        return cls(
            project_id=os.environ["GCP_PROJECT_ID"],
            archive_bucket=os.environ["ARCHIVE_BUCKET"],
            api_url=os.environ.get("OPEN_METEO_URL") or DEFAULT_URL,
            bq_location=os.environ.get("BQ_LOCATION") or "us-central1",
            triggered_by=os.environ.get("TRIGGERED_BY") or ("backfill" if start else "scheduler"),
            window_start=_parse_hour(start) if start else None,
            window_end=_parse_hour(end) if end else None,
        )


@dataclass
class Result:
    status: str  # SUCCESS | PARTIAL | FAILED | THROTTLED | NO_NEW_DATA
    run_id: str | None = None
    window_start: datetime | None = None
    window_end: datetime | None = None
    rows_read: int = 0
    rows_loaded: int = 0
    rows_rejected: int = 0
    raw_uri: str | None = None
    detail: str | None = None
    notes: list[str] = field(default_factory=list)


class WeatherJob:
    def __init__(self, cfg: Config, bq, gcs, client: OpenMeteoClient | None = None, clock=None,
                 cities: tuple[City, ...] = CITIES):
        self.cfg = cfg
        self.bq = bq
        self.gcs = gcs
        self.client = client or OpenMeteoClient(cfg.api_url)
        self.clock = clock or (lambda: datetime.now(UTC))
        self.cities = cities
        self.bytes_billed = 0

    # ------------------------------------------------------------------ run
    def run(self) -> Result:
        started_at = self.clock()
        result = self._window(started_at)
        if result.status == "NO_NEW_DATA":
            return result
        start, end = result.window_start, result.window_end
        mode = "backfill" if self.cfg.window_start else "incremental"
        result.run_id = str(uuid.uuid5(RUN_ID_NAMESPACE, f"{PIPELINE}|{mode}|{start.isoformat()}|{end.isoformat()}"))
        log.info("weather run started", extra={"run_id": result.run_id, "window_start": start, "window_end": end,
                                               "mode": mode})
        try:
            body, url = self.client.fetch_hourly(self.cities, start, end)
            result.raw_uri = self._archive(body, start, end)
            out = transform(body, self.cities, start, end)
        except ApiThrottled as e:
            # Not SUCCESS/PARTIAL, so the watermark does not move and the next run fetches this window again.
            result.status, result.detail = "THROTTLED", f"{type(e).__name__}: {e}"
            self._write_run_log(result, started_at)
            return result
        except (ApiError, ContractError) as e:
            result.status, result.detail = "FAILED", f"{type(e).__name__}: {e}"
            self._write_run_log(result, started_at)
            return result

        result.rows_read, result.rows_rejected = out.rows_read, len(out.rejects)
        ingested_at = started_at.isoformat()
        bronze = [{**row, "_run_id": result.run_id, "_raw_uri": result.raw_uri, "_ingested_at": ingested_at,
                   "demo_session_id": None} for row in out.rows]
        if bronze:
            self._load(self.cfg.bronze_table, bronze, f"fd_weather_bronze_{result.run_id}")
        if out.rejects:
            rejects = [{"rejected_at": ingested_at, "run_id": result.run_id, "demo_session_id": None,
                        "pipeline": PIPELINE, "source_ref": result.raw_uri, "record_key": r.record_key,
                        "error_code": r.error_code, "error_detail": r.error_detail,
                        "raw_record": json.dumps(r.raw_record)} for r in out.rejects]
            self._load(self.cfg.rejected_table, rejects, f"fd_weather_rejects_{result.run_id}")
        result.rows_loaded = len(bronze)
        if not bronze:
            result.status = "FAILED"
            result.detail = f"no valid rows ({result.rows_read} read, {result.rows_rejected} rejected)"
        else:
            result.status = "PARTIAL" if out.rejects else "SUCCESS"
        self._write_run_log(result, started_at, url)
        return result

    # ------------------------------------------------------------------ window / watermark
    def _window(self, now: datetime) -> Result:
        last_complete = floor_hour(now) - HOUR
        max_span = (self.cfg.max_backfill_hours - 1) * HOUR
        if self.cfg.window_start is not None:
            start, end = self.cfg.window_start, self.cfg.window_end
            if start > end or end > last_complete or end - start > max_span:
                raise ValueError(f"backfill window [{start}, {end}] must be ordered, end ≤ {last_complete}, "
                                 f"and ≤ {self.cfg.max_backfill_hours} hours")
            return Result("PENDING", window_start=start, window_end=end)

        watermark = self._watermark()
        if watermark is None:
            start = last_complete - (self.cfg.bootstrap_hours - 1) * HOUR
            log.warning("no watermark found; bootstrapping", extra={"window_start": start})
        else:
            start = watermark + HOUR
        if start > last_complete:
            log.info("no new hours to load", extra={"watermark": watermark, "last_complete_hour": last_complete})
            return Result("NO_NEW_DATA", window_start=start, window_end=last_complete)
        result = Result("PENDING", window_start=start, window_end=last_complete)
        earliest = last_complete - max_span
        if start < earliest:
            note = f"gap too large: hours {start:%Y-%m-%dT%H:%M}..{earliest - HOUR:%Y-%m-%dT%H:%M} skipped"
            log.warning(note)
            result.notes.append(note)
            result.window_start = earliest
        return result

    def _watermark(self) -> datetime | None:
        sql = f"""
            SELECT MAX(window_end) AS watermark
            FROM `{self.cfg.project_id}.{self.cfg.run_log_table}`
            WHERE pipeline = @pipeline
              AND status IN ('SUCCESS', 'PARTIAL')
              AND started_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @lookback_days DAY)
        """
        lookback_days = self.cfg.max_backfill_hours // 24 + 1
        config = bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("pipeline", "STRING", PIPELINE),
                              bigquery.ScalarQueryParameter("lookback_days", "INT64", lookback_days)],
            labels=LABELS,
        )
        job = self.bq.query(sql, job_config=config)
        rows = list(job.result())
        self.bytes_billed += job.total_bytes_billed or 0
        value = rows[0]["watermark"] if rows else None
        return value.astimezone(UTC) if value is not None else None

    # ------------------------------------------------------------------ storage
    def _archive(self, body: bytes, start: datetime, end: datetime) -> str:
        """Raw response kept unchanged for replay. Content hash in the name: identical retries write once."""
        digest = hashlib.sha256(body).hexdigest()[:12]
        name = (f"weather/window_end_date={end:%Y-%m-%d}/"
                f"{start:%Y%m%dT%H}_{end:%Y%m%dT%H}_{digest}.json")
        blob = self.gcs.bucket(self.cfg.archive_bucket).blob(name)
        try:
            blob.upload_from_string(body, content_type="application/json", if_generation_match=0)
        except PreconditionFailed:
            log.info("raw response already archived", extra={"object": name})
        return f"gs://{self.cfg.archive_bucket}/{name}"

    def _load(self, table: str, rows: list[dict], job_id: str) -> None:
        """Load job with a deterministic job_id.

        409 Conflict → an earlier attempt already submitted it: reuse it if it succeeded.
        A load job is atomic, so an earlier job that FAILED wrote nothing; retry it under a new suffix.
        """
        config = bigquery.LoadJobConfig(
            schema=self.bq.get_table(f"{self.cfg.project_id}.{table}").schema,
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            labels=LABELS,
        )
        for attempt in range(3):
            jid = job_id if attempt == 0 else f"{job_id}_retry{attempt}"
            try:
                job = self.bq.load_table_from_json(rows, f"{self.cfg.project_id}.{table}", job_config=config,
                                                   job_id=jid)
            except Conflict:
                job = self.bq.get_job(jid, location=self.cfg.bq_location)
                try:
                    job.result()
                except GoogleAPICallError as e:
                    log.warning("earlier load job failed; retrying under a new job id",
                                extra={"job_id": jid, "error": str(e)})
                    continue
                log.info("load job already done, reusing", extra={"job_id": jid})
                return
            job.result()  # a fresh job that fails raises → run fails loudly
            return
        raise RuntimeError(f"load into {table} failed 3 times (job ids {job_id}[_retryN])")

    def _write_run_log(self, result: Result, started_at: datetime, url: str | None = None) -> None:
        detail = "; ".join([*([result.detail] if result.detail else []), *result.notes]) or None
        row = {
            "run_id": result.run_id,
            "demo_session_id": None,
            "pipeline": PIPELINE,
            "source_type": "api_pull",
            "source_ref": result.raw_uri or url or self.cfg.api_url,
            "source_checksum": None,
            "target_table": self.cfg.bronze_table,
            "status": result.status,
            "started_at": started_at.isoformat(),
            "finished_at": self.clock().isoformat(),
            "rows_read": result.rows_read,
            "rows_loaded": result.rows_loaded,
            "rows_rejected": result.rows_rejected,
            "bytes_billed": self.bytes_billed,
            "error_message": detail,
            "triggered_by": self.cfg.triggered_by,
            "window_start": result.window_start.isoformat(),
            "window_end": result.window_end.isoformat(),
        }
        # status in the job id: a FAILED attempt and the later SUCCESS for the same window are both recorded
        self._load(self.cfg.run_log_table, [row], f"fd_runlog_{result.run_id}_{result.status.lower()}")
