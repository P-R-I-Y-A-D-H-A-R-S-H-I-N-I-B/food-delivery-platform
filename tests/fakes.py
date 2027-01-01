"""In-memory fakes of the GCS and BigQuery client surface used by FileLoader.

They model the behaviours the idempotency design relies on:
  - GCS generation preconditions (if_generation_match=0 → create only if absent)
  - BigQuery job_id uniqueness (submitting an existing job_id raises 409 Conflict)
"""

from __future__ import annotations

import base64
import hashlib
import itertools
from datetime import datetime

from google.api_core.exceptions import Conflict, NotFound, PreconditionFailed

_generations = itertools.count(1_000_000)


class FakeBlob:
    def __init__(self, bucket: FakeBucket, name: str):
        self.bucket = bucket
        self.name = name
        self.metadata = None

    # --- live object state ---
    def _obj(self):
        return self.bucket.objects.get(self.name)

    @property
    def generation(self):
        obj = self._obj()
        return obj["generation"] if obj else None

    @property
    def md5_hash(self):
        obj = self._obj()
        return base64.b64encode(hashlib.md5(obj["data"]).digest()).decode() if obj else None

    crc32c = None

    def _check(self, if_generation_match):
        if if_generation_match is None:
            return
        current = self.generation or 0
        if int(current) != int(if_generation_match):
            raise PreconditionFailed(f"generation {current} != {if_generation_match}")

    def upload_from_string(self, data, content_type=None, if_generation_match=None):
        self._check(if_generation_match)
        if isinstance(data, str):
            data = data.encode()
        self.bucket.objects[self.name] = {"data": data, "generation": next(_generations),
                                          "metadata": self.metadata}

    def download_as_bytes(self, if_generation_match=None):
        if self._obj() is None:
            raise NotFound(self.name)
        self._check(if_generation_match)
        return self._obj()["data"]

    def reload(self):
        if self._obj() is None:
            raise NotFound(self.name)
        self.metadata = self._obj()["metadata"]

    def delete(self, if_generation_match=None):
        if self._obj() is None:
            raise NotFound(self.name)
        self._check(if_generation_match)
        del self.bucket.objects[self.name]


class FakeBucket:
    def __init__(self, name: str):
        self.name = name
        self.objects: dict[str, dict] = {}

    def blob(self, name):
        return FakeBlob(self, name)

    def get_blob(self, name):
        if name not in self.objects:
            return None
        blob = FakeBlob(self, name)
        blob.metadata = self.objects[name]["metadata"]
        return blob

    fail_next_copy: Exception | None = None

    def copy_blob(self, blob, dest, new_name, if_generation_match=None, source_generation=None):
        if FakeBucket.fail_next_copy is not None:
            error, FakeBucket.fail_next_copy = FakeBucket.fail_next_copy, None
            raise error
        target = dest.blob(new_name)
        target._check(if_generation_match)
        src = blob.bucket.objects[blob.name]
        dest.objects[new_name] = {"data": src["data"], "generation": next(_generations),
                                  "metadata": src["metadata"]}
        return target


class FakeGcs:
    def __init__(self, *names):
        self.buckets = {n: FakeBucket(n) for n in names}

    def bucket(self, name):
        return self.buckets[name]

    def put(self, bucket, name, data: bytes, metadata=None) -> str:
        blob = self.bucket(bucket).blob(name)
        blob.metadata = metadata
        blob.upload_from_string(data)
        return str(blob.generation)


class _Table:
    schema: list = []


class FakeJob:
    def __init__(self, error=None):
        self.error = error

    def result(self):
        if self.error:
            raise self.error


class FakeQueryJob:
    def __init__(self, rows, total_bytes_billed):
        self._rows = rows
        self.total_bytes_billed = total_bytes_billed

    def result(self):
        return self._rows


class FakeBq:
    def __init__(self, location: str = "us-central1"):
        self.location = location  # like real BigQuery: get_job must name the job's location, or it is "not found"
        self.rows: dict[str, list[dict]] = {}
        self.jobs: dict[str, FakeJob] = {}
        self.fail_next_load_on: dict[str, Exception] = {}  # table suffix → error to raise once (job not created)
        self.fail_job_on: dict[str, Exception] = {}  # table suffix → job is created but FAILS once (writes nothing)
        self.queries: list[tuple[str, object]] = []

    def get_table(self, ref):
        return _Table()

    def load_table_from_json(self, rows, table, job_config=None, job_id=None):
        if job_id in self.jobs:
            raise Conflict(f"Already Exists: Job {job_id}")
        for suffix, error in list(self.fail_next_load_on.items()):
            if table.endswith(suffix):
                del self.fail_next_load_on[suffix]
                raise error
        for suffix, error in list(self.fail_job_on.items()):
            if table.endswith(suffix):
                del self.fail_job_on[suffix]
                self.jobs[job_id] = FakeJob(error)
                return self.jobs[job_id]
        self.rows.setdefault(table.split(".", 1)[1], []).extend(rows)
        self.jobs[job_id] = FakeJob()
        return self.jobs[job_id]

    def query(self, sql, job_config=None):
        """Supports only the weather watermark query."""
        self.queries.append((sql, job_config))
        params = {p.name: p.value for p in job_config.query_parameters}
        if "MAX(window_end)" not in sql:
            raise NotImplementedError(sql)
        ends = [datetime.fromisoformat(r["window_end"]) for r in self.table("fd_ops.load_run_log")
                if r["pipeline"] == params["pipeline"] and r["status"] in ("SUCCESS", "PARTIAL")
                and r.get("window_end")]
        return FakeQueryJob([{"watermark": max(ends) if ends else None}], 10 * 1024 * 1024)

    def get_job(self, job_id, location=None):
        if location != self.location or job_id not in self.jobs:
            raise NotFound(f"Not found: Job {job_id} (location={location!r})")
        return self.jobs[job_id]

    def table(self, name) -> list[dict]:
        return self.rows.get(name, [])
