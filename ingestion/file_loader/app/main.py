"""Cloud Run HTTP entry point. Eventarc delivers GCS "object finalized" events as CloudEvents (binary mode).

Response codes drive Eventarc's retry behaviour:
  2xx → event done (also for bad files: they are quarantined; retrying would not fix bad data)
  5xx → transient failure; Eventarc retries with backoff
"""

from __future__ import annotations

import json
import logging
import sys
from functools import lru_cache

from fastapi import FastAPI, Request, Response
from google.cloud import bigquery, storage

from .loader import Config, FileEvent, FileLoader


class _JsonFormatter(logging.Formatter):
    """Cloud Logging parses JSON lines on stdout into structured logs."""

    _skip = set(logging.LogRecord("", 0, "", 0, "", None, None).__dict__) | {"message"}

    def format(self, record):
        payload = {"severity": record.levelname, "message": record.getMessage(), "logger": record.name}
        payload.update({k: v for k, v in record.__dict__.items() if k not in self._skip})
        return json.dumps(payload, default=str)


_handler = logging.StreamHandler(sys.stdout)
_handler.setFormatter(_JsonFormatter())
logging.basicConfig(level=logging.INFO, handlers=[_handler], force=True)
log = logging.getLogger("file_loader")

app = FastAPI(title="fd-file-loader")


@lru_cache(maxsize=1)
def get_loader() -> FileLoader:
    cfg = Config.from_env()
    bq = bigquery.Client(project=cfg.project_id, location=cfg.bq_location)
    return FileLoader(cfg, storage.Client(project=cfg.project_id), bq)


@app.get("/healthz")
def healthz():
    return {"status": "ok"}


@app.post("/")
async def handle_event(request: Request):
    ce_type = request.headers.get("ce-type", "")
    if ce_type != "google.cloud.storage.object.v1.finalized":
        log.info("ignoring event type", extra={"ce_type": ce_type})
        return Response(status_code=204)

    body = await request.json()
    event = FileEvent(bucket=body["bucket"], name=body["name"], generation=str(body["generation"]))
    log.info("event received", extra={"ce_id": request.headers.get("ce-id"), "object": f"{event.bucket}/{event.name}"})

    result = get_loader().handle(event)  # exceptions → 500 → Eventarc retry
    log.info("event handled", extra={"object": event.name, "status": result.status, "run_id": result.run_id,
                                     "rows_loaded": result.rows_loaded, "rows_rejected": result.rows_rejected,
                                     "detail": result.detail})
    return {"status": result.status, "run_id": result.run_id, "rows_loaded": result.rows_loaded,
            "rows_rejected": result.rows_rejected, "detail": result.detail}
