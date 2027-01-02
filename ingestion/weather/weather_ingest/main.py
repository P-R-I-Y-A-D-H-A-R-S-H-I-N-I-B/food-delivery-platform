"""Cloud Run job entry point. Exit code 0 = run OK (or nothing new); 1 = failed (Cloud Run retries, then alerts)."""

from __future__ import annotations

import json
import logging
import sys

from google.cloud import bigquery, storage

from .job import Config, WeatherJob


class _JsonFormatter(logging.Formatter):
    """Cloud Logging parses JSON lines on stdout into structured logs."""

    _skip = set(logging.LogRecord("", 0, "", 0, "", None, None).__dict__) | {"message"}

    def format(self, record):
        payload = {"severity": record.levelname, "message": record.getMessage(), "logger": record.name}
        payload.update({k: v for k, v in record.__dict__.items() if k not in self._skip})
        if record.exc_info:
            payload["stack_trace"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def outcome(status: str) -> tuple[int, int]:
    """(log level, exit code) for a finished run. FAILED is ERROR + exit 1: the FAILED alert emails at once.
    THROTTLED (provider quota, HTTP 429) is WARNING + exit 0: no email and no Cloud Run retry burning more quota;
    the next hourly run back-fills, and the STALE alert (no OK run for 2 h) catches a long outage."""
    if status == "FAILED":
        return logging.ERROR, 1
    if status == "THROTTLED":
        return logging.WARNING, 0
    return logging.INFO, 0


def main() -> int:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(_JsonFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)
    log = logging.getLogger("weather")
    try:
        cfg = Config.from_env()
        bq = bigquery.Client(project=cfg.project_id, location=cfg.bq_location)
        result = WeatherJob(cfg, bq, storage.Client(project=cfg.project_id)).run()
    except Exception:
        log.exception("weather run crashed", extra={"event": "weather_run_finished", "status": "CRASHED"})
        return 1
    level, exit_code = outcome(result.status)
    log.log(level, "weather run finished", extra={
        "event": "weather_run_finished", "status": result.status, "run_id": result.run_id,
        "window_start": result.window_start, "window_end": result.window_end, "rows_read": result.rows_read,
        "rows_loaded": result.rows_loaded, "rows_rejected": result.rows_rejected, "raw_uri": result.raw_uri,
        "detail": result.detail, "notes": result.notes})
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
