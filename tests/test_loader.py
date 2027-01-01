from datetime import UTC, datetime

import pytest
from app.loader import Config, FileEvent, FileLoader
from app.validation import REQUIRED_FIELDS
from fakes import FakeBq, FakeBucket, FakeGcs
from google.api_core.exceptions import BadRequest

LANDING, ARCHIVE, QUARANTINE = "landing", "archive", "quarantine"
NOW = datetime(2026, 12, 11, 12, 0, tzinfo=UTC)
HEADER = ",".join(REQUIRED_FIELDS)
GOOD = "R0001,Spice House,Chennai,M00000{n},Item {n},main,120,true,true,2026-12-11T10:00:00Z"
BAD = "R0001,Spice House,Atlantis,M000999,Bad Item,main,120,true,true,2026-12-11T10:00:00Z"


def csv_file(good=3, bad=0) -> bytes:
    lines = [HEADER] + [GOOD.format(n=i) for i in range(good)] + [BAD] * bad
    return ("\n".join(lines) + "\n").encode()


@pytest.fixture
def env():
    gcs, bq = FakeGcs(LANDING, ARCHIVE, QUARANTINE), FakeBq()
    loader = FileLoader(Config("proj", ARCHIVE, QUARANTINE), gcs, bq, clock=lambda: NOW)
    return gcs, bq, loader


def drop(gcs, name="incoming/menus/a.csv", data=None, session="s1"):
    gen = gcs.put(LANDING, name, data if data is not None else csv_file(), {"demo-session-id": session})
    return FileEvent(LANDING, name, gen)


def runlog_statuses(bq):
    return [r["status"] for r in bq.table("fd_ops.load_run_log")]


def test_partial_file_loads_good_rows_and_rejects_bad(env):
    gcs, bq, loader = env
    result = loader.handle(drop(gcs, data=csv_file(good=3, bad=1)))

    assert result.status == "PARTIAL"
    assert (result.rows_read, result.rows_loaded, result.rows_rejected) == (4, 3, 1)
    bronze = bq.table("fd_bronze.menus_raw")
    assert len(bronze) == 3 and {r["demo_session_id"] for r in bronze} == {"s1"}
    assert bq.table("fd_ops.rejected_records")[0]["error_code"] == "INVALID_ENUM"
    assert runlog_statuses(bq) == ["PARTIAL"]
    assert gcs.bucket(LANDING).objects == {}  # moved out of landing
    assert any(n.startswith("menus/ingest_date=2026-12-11/") for n in gcs.bucket(ARCHIVE).objects)


def test_redelivered_event_after_success_is_ignored(env):
    gcs, bq, loader = env
    event = drop(gcs)
    assert loader.handle(event).status == "SUCCESS"
    assert loader.handle(event).status == "IGNORED"
    assert len(bq.table("fd_bronze.menus_raw")) == 3
    assert runlog_statuses(bq) == ["SUCCESS"]


def test_same_content_dropped_twice_is_skipped(env):
    gcs, bq, loader = env
    assert loader.handle(drop(gcs, name="incoming/menus/a.csv")).status == "SUCCESS"
    second = loader.handle(drop(gcs, name="incoming/menus/a_copy.csv"))

    assert second.status == "SKIPPED_DUPLICATE"
    assert len(bq.table("fd_bronze.menus_raw")) == 3  # not 6
    assert runlog_statuses(bq) == ["SUCCESS", "SKIPPED_DUPLICATE"]
    assert any(n.startswith("duplicates/") for n in gcs.bucket(ARCHIVE).objects)


def test_broken_file_goes_to_quarantine(env):
    gcs, bq, loader = env
    data = (HEADER.replace(",price_inr", "") + "\nx\n").encode()
    result = loader.handle(drop(gcs, data=data))

    assert result.status == "FAILED"
    assert bq.table("fd_bronze.menus_raw") == []
    assert bq.table("fd_ops.rejected_records")[0]["error_code"] == "SCHEMA_MISMATCH"
    assert len(gcs.bucket(QUARANTINE).objects) == 1 and gcs.bucket(LANDING).objects == {}


def test_all_rows_rejected_goes_to_quarantine(env):
    gcs, bq, loader = env
    result = loader.handle(drop(gcs, data=csv_file(good=0, bad=2)))
    assert result.status == "FAILED" and result.rows_rejected == 2
    assert len(gcs.bucket(QUARANTINE).objects) == 1


def test_crash_before_bronze_load_releases_claim_and_retry_succeeds(env):
    gcs, bq, loader = env
    event = drop(gcs)
    bq.fail_next_load_on["menus_raw"] = RuntimeError("BigQuery unavailable")

    with pytest.raises(RuntimeError):
        loader.handle(event)
    assert not any(n.startswith("_manifests/") for n in gcs.bucket(ARCHIVE).objects)  # claim released

    assert loader.handle(event).status == "SUCCESS"  # Eventarc retry
    assert len(bq.table("fd_bronze.menus_raw")) == 3


@pytest.mark.parametrize("fail_point", ["run_log", "file_move"])
def test_crash_after_bronze_load_does_not_duplicate_rows_on_retry(env, fail_point):
    gcs, bq, loader = env
    event = drop(gcs, data=csv_file(good=3, bad=1))
    if fail_point == "run_log":
        bq.fail_next_load_on["load_run_log"] = RuntimeError("crash after bronze + rejects were loaded")
    else:
        FakeBucket.fail_next_copy = RuntimeError("GCS copy failed after all BigQuery writes")

    with pytest.raises(RuntimeError):
        loader.handle(event)
    assert len(bq.table("fd_bronze.menus_raw")) == 3
    assert event.name in gcs.bucket(LANDING).objects  # file still in landing → retry possible

    # Eventarc retry: same object + generation → same job_ids → 409 Conflict → no second append.
    assert loader.handle(event).status == "PARTIAL"
    assert len(bq.table("fd_bronze.menus_raw")) == 3
    assert len(bq.table("fd_ops.rejected_records")) == 1
    assert runlog_statuses(bq) == ["PARTIAL"]
    assert gcs.bucket(LANDING).objects == {}


def test_earlier_failed_load_job_does_not_block_retries(env):
    gcs, bq, loader = env
    event = drop(gcs, data=csv_file(good=3, bad=0))
    bq.fail_job_on["menus_raw"] = BadRequest("load job failed")  # job exists (same job_id) but FAILED
    with pytest.raises(BadRequest):
        loader.handle(event)
    assert bq.table("fd_bronze.menus_raw") == []

    # Eventarc retry: same job_id → 409 → existing job FAILED (wrote nothing) → new job id, loaded once.
    assert loader.handle(event).status == "SUCCESS"
    assert len(bq.table("fd_bronze.menus_raw")) == 3
    assert any(j.endswith("_retry1") for j in bq.jobs)


def test_non_menu_objects_are_ignored(env):
    gcs, bq, loader = env
    gen = gcs.put(LANDING, "incoming/other/x.csv", b"a")
    assert loader.handle(FileEvent(LANDING, "incoming/other/x.csv", gen)).status == "IGNORED"
    assert bq.rows == {}


def test_invalid_session_id_is_dropped(env):
    gcs, bq, loader = env
    loader.handle(drop(gcs, session="bad id; DROP TABLE"))
    assert {r["demo_session_id"] for r in bq.table("fd_bronze.menus_raw")} == {None}
