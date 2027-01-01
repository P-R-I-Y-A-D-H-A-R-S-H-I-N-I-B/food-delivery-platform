"""Orchestrates one file load: claim → parse → validate → load bronze/rejects → move file → run log.

Idempotency (Eventarc delivers events AT LEAST once, and partners re-send files):
  1. Stale/redelivered events: the event's object generation must still be the live object in landing.
  2. Same file content dropped twice: a manifest object per content checksum is created with
     if_generation_match=0 (atomic "create only if absent"). The second copy is SKIPPED_DUPLICATE.
  3. Crash + retry: run_id and every BigQuery load job_id are derived from (object, generation).
     A retried load job hits 409 Conflict instead of appending the same rows twice.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from google.api_core.exceptions import Conflict, GoogleAPICallError, NotFound, PreconditionFailed
from google.cloud import bigquery, storage

from .parsing import FileError, parse_file
from .validation import dedup_key, validate_menu_row

log = logging.getLogger("file_loader")

PIPELINE = "file_loader.menus"
RUN_ID_NAMESPACE = uuid.UUID("6f1c8f5e-3d0b-4c8e-9a51-2f7e9b0c4d11")
SESSION_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
STALE_CLAIM_AFTER = timedelta(minutes=15)


@dataclass(frozen=True)
class Config:
    project_id: str
    archive_bucket: str
    quarantine_bucket: str
    bq_location: str = "us-central1"  # BigQuery jobs are regional: get_job must name the location
    menus_prefix: str = "incoming/menus/"
    bronze_table: str = "fd_bronze.menus_raw"
    run_log_table: str = "fd_ops.load_run_log"
    rejected_table: str = "fd_ops.rejected_records"

    @classmethod
    def from_env(cls) -> Config:
        return cls(
            project_id=os.environ["GCP_PROJECT_ID"],
            archive_bucket=os.environ["ARCHIVE_BUCKET"],
            quarantine_bucket=os.environ["QUARANTINE_BUCKET"],
            bq_location=os.environ.get("BQ_LOCATION") or "us-central1",
        )


@dataclass(frozen=True)
class FileEvent:
    bucket: str
    name: str
    generation: str
    triggered_by: str = "eventarc"


@dataclass
class Result:
    status: str  # SUCCESS | PARTIAL | FAILED | SKIPPED_DUPLICATE | IGNORED
    run_id: str | None = None
    rows_read: int = 0
    rows_loaded: int = 0
    rows_rejected: int = 0
    detail: str | None = None


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _safe_session_id(metadata: dict | None) -> str | None:
    value = (metadata or {}).get("demo-session-id")
    return value if value and SESSION_ID_RE.match(value) else None


class FileLoader:
    def __init__(self, cfg: Config, gcs: storage.Client, bq: bigquery.Client, clock=_utcnow):
        self.cfg = cfg
        self.gcs = gcs
        self.bq = bq
        self.clock = clock
        self._schemas: dict[str, list] = {}

    # ------------------------------------------------------------------ entry point
    def handle(self, event: FileEvent) -> Result:
        if not event.name.startswith(self.cfg.menus_prefix) or event.name.endswith("/"):
            return Result("IGNORED", detail="not a menus file")

        blob = self.gcs.bucket(event.bucket).get_blob(event.name)
        if blob is None or str(blob.generation) != str(event.generation):
            # Already processed and moved, or overwritten by a newer upload (that upload has its own event).
            return Result("IGNORED", detail="object no longer live in landing (redelivery or overwritten)")

        started_at = self.clock()
        run_id = str(uuid.uuid5(RUN_ID_NAMESPACE, f"{event.bucket}/{event.name}#{event.generation}"))
        session_id = _safe_session_id(blob.metadata)
        checksum = blob.md5_hash or f"crc32c:{blob.crc32c}"
        content_id = hashlib.sha256(checksum.encode()).hexdigest()[:32]
        source_ref = f"gs://{event.bucket}/{event.name}"
        ctx = dict(
            event=event, blob=blob, run_id=run_id, session_id=session_id, checksum=checksum,
            content_id=content_id, source_ref=source_ref, started_at=started_at,
        )

        claim = self._claim(ctx)
        if claim == "SAME_OBJECT":
            return Result("IGNORED", run_id, detail="already claimed by an earlier delivery of this event")
        if claim == "DUPLICATE":
            return self._finish_duplicate(ctx)

        try:
            return self._process(ctx)
        except FileError as exc:
            return self._finish_failed_file(ctx, exc)
        except Exception:
            # Transient/unexpected: release the claim so Eventarc's retry can redo the work.
            self._release_claim(ctx)
            raise

    # ------------------------------------------------------------------ claim / manifest
    def _manifest_blob(self, content_id: str) -> storage.Blob:
        return self.gcs.bucket(self.cfg.archive_bucket).blob(f"_manifests/menus/{content_id}.json")

    def _claim(self, ctx) -> str:
        manifest = self._manifest_blob(ctx["content_id"])
        body = json.dumps({
            "source": ctx["source_ref"], "generation": str(ctx["event"].generation),
            "run_id": ctx["run_id"], "status": "RUNNING", "claimed_at": ctx["started_at"].isoformat(),
        })
        try:
            manifest.upload_from_string(body, content_type="application/json", if_generation_match=0)
            return "CLAIMED"
        except PreconditionFailed:
            pass

        manifest.reload()
        existing = json.loads(manifest.download_as_bytes(if_generation_match=manifest.generation))
        same_object = (existing.get("source") == ctx["source_ref"]
                       and existing.get("generation") == str(ctx["event"].generation))
        stale = (existing.get("status") == "RUNNING"
                 and ctx["started_at"] - datetime.fromisoformat(existing["claimed_at"]) > STALE_CLAIM_AFTER)
        if stale:
            # The earlier worker died mid-run without releasing; take over atomically.
            try:
                manifest.upload_from_string(body, content_type="application/json",
                                            if_generation_match=manifest.generation)
                log.warning("took over stale claim", extra={"run_id": ctx["run_id"]})
                return "CLAIMED"
            except PreconditionFailed:
                return "SAME_OBJECT"
        return "SAME_OBJECT" if same_object else "DUPLICATE"

    def _release_claim(self, ctx) -> None:
        try:
            self._manifest_blob(ctx["content_id"]).delete()
        except NotFound:
            pass

    def _finalize_manifest(self, ctx, status: str, archived_to: str) -> None:
        self._manifest_blob(ctx["content_id"]).upload_from_string(
            json.dumps({
                "source": ctx["source_ref"], "generation": str(ctx["event"].generation),
                "run_id": ctx["run_id"], "status": status, "claimed_at": ctx["started_at"].isoformat(),
                "archived_to": archived_to,
            }),
            content_type="application/json",
        )

    # ------------------------------------------------------------------ main path
    def _process(self, ctx) -> Result:
        event, blob = ctx["event"], ctx["blob"]
        data = blob.download_as_bytes(if_generation_match=blob.generation)
        parsed = parse_file(event.name, data)
        now = self.clock()

        bronze_rows, rejected_rows, seen = [], [], set()
        for row in parsed.rows:
            ref = f"{ctx['source_ref']}#row={row.row_number}"
            if row.raw is None:
                rejected_rows.append(self._reject(ctx, ref, None, "PARSE_ERROR", row.parse_error, row.raw_text))
                continue
            result = validate_menu_row(row.raw, now=now)
            if not result.is_valid:
                detail = "; ".join(f"{e.code}: {e.detail}" for e in result.errors)
                rejected_rows.append(self._reject(ctx, ref, str(row.raw.get("item_id") or "") or None,
                                                  result.errors[0].code, detail, row.raw_text))
                continue
            key = dedup_key(result.record)
            if key in seen:
                rejected_rows.append(self._reject(ctx, ref, result.record["item_id"], "DUPLICATE_IN_FILE",
                                                  "same restaurant_id, item_id, updated_at seen earlier in file",
                                                  row.raw_text))
                continue
            seen.add(key)
            extra = {c: row.raw.get(c) for c in parsed.extra_columns if c in row.raw}
            bronze_rows.append({
                **result.record,
                "_extra_fields": json.dumps(extra, default=str) if extra else None,
                "_run_id": ctx["run_id"],
                "_source_file": ctx["source_ref"],
                "_source_row_number": row.row_number,
                "_ingested_at": now.isoformat(),
                "demo_session_id": ctx["session_id"],
            })

        job_suffix = f"{ctx['content_id']}_{event.generation}"
        if bronze_rows:
            self._load(self.cfg.bronze_table, bronze_rows, f"fd_menus_bronze_{job_suffix}")
        if rejected_rows:
            self._load(self.cfg.rejected_table, rejected_rows, f"fd_menus_rejects_{job_suffix}")

        # Order matters: every BigQuery write (deterministic job_id → safe to repeat) happens BEFORE the
        # file leaves landing. If anything fails, the file is still in landing and the retry redoes the
        # remaining steps without duplicating rows. A file where every row failed goes to quarantine.
        dest_bucket = self.cfg.archive_bucket if bronze_rows else self.cfg.quarantine_bucket
        dest_name = self._archive_name(event, now)
        status = "SUCCESS" if not rejected_rows else ("PARTIAL" if bronze_rows else "FAILED")
        notes = [f"file -> gs://{dest_bucket}/{dest_name}"]
        if parsed.extra_columns:
            notes.insert(0, f"schema drift: extra columns kept in _extra_fields: {parsed.extra_columns}")
        if not bronze_rows:
            notes.insert(0, "every row was rejected")
        result = Result(status, ctx["run_id"], len(parsed.rows), len(bronze_rows), len(rejected_rows),
                        "; ".join(notes))
        self._write_run_log(ctx, result, target=self.cfg.bronze_table)
        self._finalize_manifest(ctx, status, f"gs://{dest_bucket}/{dest_name}")
        self._move(blob, dest_bucket, dest_name)
        log.info("file processed", extra={"run_id": ctx["run_id"], "status": status,
                                          "rows_loaded": result.rows_loaded, "rows_rejected": result.rows_rejected})
        return result

    def _finish_failed_file(self, ctx, exc: FileError) -> Result:
        dest_name = self._archive_name(ctx["event"], self.clock())
        moved_to = f"gs://{self.cfg.quarantine_bucket}/{dest_name}"
        self._load(self.cfg.rejected_table,
                   [self._reject(ctx, ctx["source_ref"], None, exc.code, exc.detail, None)],
                   f"fd_menus_rejects_{ctx['content_id']}_{ctx['event'].generation}")
        result = Result("FAILED", ctx["run_id"], detail=f"{exc.code}: {exc.detail}; file -> {moved_to}")
        self._write_run_log(ctx, result, target=None)
        self._finalize_manifest(ctx, "FAILED", moved_to)
        self._move(ctx["blob"], self.cfg.quarantine_bucket, dest_name)
        log.warning("file quarantined", extra={"run_id": ctx["run_id"], "code": exc.code})
        return result

    def _finish_duplicate(self, ctx) -> Result:
        dest_name = f"duplicates/{self._archive_name(ctx['event'], self.clock())}"
        moved_to = f"gs://{self.cfg.archive_bucket}/{dest_name}"
        result = Result("SKIPPED_DUPLICATE", ctx["run_id"],
                        detail=f"same content (checksum {ctx['checksum']}) was already loaded; file -> {moved_to}")
        self._write_run_log(ctx, result, target=None)
        self._move(ctx["blob"], self.cfg.archive_bucket, dest_name)
        return result

    # ------------------------------------------------------------------ helpers
    def _reject(self, ctx, source_ref, record_key, code, detail, raw_text) -> dict:
        return {
            "rejected_at": self.clock().isoformat(),
            "run_id": ctx["run_id"],
            "demo_session_id": ctx["session_id"],
            "pipeline": PIPELINE,
            "source_ref": source_ref,
            "record_key": record_key,
            "error_code": code,
            "error_detail": detail,
            "raw_record": raw_text,
        }

    def _archive_name(self, event: FileEvent, now: datetime) -> str:
        relative = event.name[len(self.cfg.menus_prefix):]
        return f"menus/ingest_date={now:%Y-%m-%d}/gen={event.generation}/{relative}"

    def _move(self, blob: storage.Blob, dest_bucket: str, dest_name: str) -> str:
        dest = self.gcs.bucket(dest_bucket)
        try:
            blob.bucket.copy_blob(blob, dest, dest_name, if_generation_match=0,
                                  source_generation=blob.generation)
        except PreconditionFailed:
            pass  # already copied by an earlier attempt
        try:
            blob.delete(if_generation_match=blob.generation)
        except NotFound:
            pass
        return f"gs://{dest_bucket}/{dest_name}"

    def _table(self, table: str) -> str:
        return f"{self.cfg.project_id}.{table}"

    def _schema(self, table: str) -> list:
        if table not in self._schemas:
            self._schemas[table] = self.bq.get_table(self._table(table)).schema
        return self._schemas[table]

    def _load(self, table: str, rows: list[dict], job_id: str) -> None:
        """Batch load job (free, unlike streaming inserts) with a deterministic job_id for idempotency.

        409 Conflict → an earlier attempt already submitted it: reuse it if it succeeded.
        A load job is atomic, so an earlier job that FAILED wrote nothing; retry it under a new suffix.
        """
        config = bigquery.LoadJobConfig(
            schema=self._schema(table),
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            labels={"project": "food-delivery-platform", "pipeline": "file-loader-menus"},
        )
        for attempt in range(3):
            jid = job_id if attempt == 0 else f"{job_id}_retry{attempt}"
            try:
                job = self.bq.load_table_from_json(rows, self._table(table), job_config=config, job_id=jid)
            except Conflict:
                job = self.bq.get_job(jid, location=self.cfg.bq_location)
                try:
                    job.result()
                except GoogleAPICallError as e:
                    log.warning("earlier load job failed; retrying under a new job id",
                                extra={"job_id": jid, "error": str(e)})
                    continue
                log.info("load job already exists, reusing", extra={"job_id": jid})
                return
            job.result()  # raises if the load failed → 500 → retried by Eventarc
            return
        raise RuntimeError(f"load into {table} failed 3 times (job ids {job_id}[_retryN])")

    def _write_run_log(self, ctx, result: Result, target: str | None) -> None:
        row = {
            "run_id": ctx["run_id"],
            "demo_session_id": ctx["session_id"],
            "pipeline": PIPELINE,
            "source_type": "file",
            "source_ref": ctx["source_ref"],
            "source_checksum": ctx["checksum"],
            "target_table": target,
            "status": result.status,
            "started_at": ctx["started_at"].isoformat(),
            "finished_at": self.clock().isoformat(),
            "rows_read": result.rows_read,
            "rows_loaded": result.rows_loaded,
            "rows_rejected": result.rows_rejected,
            "bytes_billed": 0,  # load jobs are free
            "error_message": result.detail,
            "triggered_by": ctx["event"].triggered_by,
        }
        self._load(self.cfg.run_log_table, [row], f"fd_runlog_{ctx['run_id']}")
