"""Public payment-webhook receiver (Cloud Run).

Order of checks, cheapest first, so junk is refused before it costs anything:
  1. size      > 64 KB                          → 413
  2. signature missing / wrong / stale            → 401   (WARNING log; nothing stored: attackers can't fill tables)
  3. body is not a valid payment event (signed)   → 200 {"status": "rejected"} + row in fd_ops.rejected_records
     (2xx so the provider stops retrying a payload that will never become valid; nothing is dropped silently)
  4. valid → publish to Pub/Sub, wait for the ack → 200 {"status": "accepted"}
     publish failed → 503, the provider retries (we never answer 2xx for an event we did not store)

Duplicate deliveries (provider retries) are all published; fd_silver.payments keeps one row per event_id.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import sys
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Protocol

from fastapi import FastAPI, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse

from .signature import HEADER, SignatureError, verify
from .validation import envelope, validate

PIPELINE = "webhook.payments"
MAX_BODY_BYTES = 64 * 1024

log = logging.getLogger("payments_webhook")


class _JsonFormatter(logging.Formatter):
    """Cloud Logging parses JSON lines on stdout into structured logs."""

    _skip = set(logging.LogRecord("", 0, "", 0, "", None, None).__dict__) | {"message"}

    def format(self, record):
        payload = {"severity": record.levelname, "message": record.getMessage(), "logger": record.name}
        payload.update({k: v for k, v in record.__dict__.items() if k not in self._skip})
        if record.exc_info:
            payload["stack_trace"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


class Publisher(Protocol):
    def publish(self, data: bytes, attributes: dict[str, str]) -> str: ...


class RejectSink(Protocol):
    def write(self, row: dict) -> None: ...


@dataclass
class Deps:
    secrets: list[bytes]
    publisher: Publisher
    rejects: RejectSink
    clock: callable = time.time


class PubSubPublisher:
    def __init__(self, project_id: str, topic: str):
        from google.cloud import pubsub_v1

        self.client = pubsub_v1.PublisherClient()
        self.topic = self.client.topic_path(project_id, topic)

    def publish(self, data: bytes, attributes: dict[str, str]) -> str:
        return self.client.publish(self.topic, data, **attributes).result(timeout=10)


class BigQueryRejectSink:
    def __init__(self, project_id: str, table: str, location: str):
        from google.cloud import bigquery

        self.client = bigquery.Client(project=project_id, location=location)
        self.table = f"{project_id}.{table}"

    def write(self, row: dict) -> None:
        # row_ids: best-effort dedup of provider retries of the same bad payload
        row_id = hashlib.sha256(f"{row['record_key']}|{row['raw_record']}".encode()).hexdigest()
        errors = self.client.insert_rows_json(self.table, [row], row_ids=[row_id])
        if errors:
            raise RuntimeError(f"reject insert failed: {errors}")


def real_deps() -> Deps:
    project = os.environ["GCP_PROJECT_ID"]
    secrets = [s.strip().encode() for s in os.environ["WEBHOOK_SECRETS"].split(",") if s.strip()]
    if not secrets:
        raise RuntimeError("WEBHOOK_SECRETS is empty")
    return Deps(
        secrets=secrets,
        publisher=PubSubPublisher(project, os.environ.get("PAYMENTS_TOPIC", "fd-payments")),
        rejects=BigQueryRejectSink(project, "fd_ops.rejected_records", os.environ.get("BQ_LOCATION", "us-central1")),
    )


def create_app(deps_factory=real_deps) -> FastAPI:
    app = FastAPI(title="fd-payments-webhook")
    state: dict[str, Deps] = {}

    def deps() -> Deps:
        if "deps" not in state:
            state["deps"] = deps_factory()
        return state["deps"]

    @app.get("/healthz")
    def healthz():
        return {"status": "ok"}

    @app.post("/webhooks/payments")
    async def receive(request: Request):
        d = deps()
        declared = request.headers.get("content-length")
        if declared and declared.isdigit() and int(declared) > MAX_BODY_BYTES:
            return _refuse(413, "body too large")
        body = await request.body()
        if len(body) > MAX_BODY_BYTES:
            return _refuse(413, "body too large")

        now = d.clock()
        try:
            verify(d.secrets, body, request.headers.get(HEADER), int(now))
        except SignatureError as e:
            log.warning("webhook refused: bad signature", extra={"reason": str(e), "bytes": len(body),
                                                                  "event": "webhook_refused"})
            return _refuse(401, "invalid signature")

        received_at = datetime.fromtimestamp(now, UTC)
        try:
            event = json.loads(body)
        except ValueError:
            event = None
        errors = validate(event, received_at) if event is not None else [("PARSE_ERROR", "body is not JSON")]
        if errors:
            event_id = event.get("event_id") if isinstance(event, dict) else None
            row = {
                "rejected_at": received_at.isoformat(), "run_id": None,
                "demo_session_id": _session(event), "pipeline": PIPELINE, "source_ref": "POST /webhooks/payments",
                "record_key": str(event_id)[:100] if event_id else None,
                "error_code": errors[0][0], "error_detail": "; ".join(f"{c}: {m}" for c, m in errors)[:1000],
                "raw_record": body.decode("utf-8", errors="replace")[:10000],
            }
            try:
                await run_in_threadpool(d.rejects.write, row)
            except Exception:
                log.exception("could not record rejected webhook", extra={"event_id": event_id})
                return _refuse(503, "temporarily unavailable")  # provider retries; reject is not lost
            log.info("webhook rejected", extra={"event": "webhook_rejected", "event_id": event_id,
                                                "error_code": errors[0][0], "errors": errors})
            return JSONResponse({"status": "rejected", "errors": [c for c, _ in errors]}, status_code=200)

        message = envelope(event, body)
        try:
            message_id = await run_in_threadpool(
                d.publisher.publish, json.dumps(message).encode(),
                {"event_id": message["event_id"], "event_type": message["event_type"]},
            )
        except Exception:
            log.exception("publish to Pub/Sub failed", extra={"event_id": message["event_id"]})
            return _refuse(503, "temporarily unavailable")
        log.info("webhook accepted", extra={"event": "webhook_accepted", "event_id": message["event_id"],
                                            "event_type": message["event_type"], "message_id": message_id})
        return {"status": "accepted", "event_id": message["event_id"]}

    return app


def _session(event) -> str | None:
    if isinstance(event, dict) and isinstance(event.get("metadata"), dict):
        value = event["metadata"].get("demo_session_id")
        return value if isinstance(value, str) and len(value) <= 64 else None
    return None


def _refuse(status: int, message: str) -> JSONResponse:
    return JSONResponse({"status": "error", "error": message}, status_code=status)


def _configure_logging() -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(_JsonFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)


if os.environ.get("K_SERVICE"):  # running on Cloud Run
    _configure_logging()
app = create_app()
