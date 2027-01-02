"""Weather pull: watermark/incremental windows, idempotency under retries, API retry policy, DQ rejects."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from fakes import FakeBq, FakeGcs
from google.api_core.exceptions import BadRequest, ServiceUnavailable
from weather_ingest.cities import CITIES
from weather_ingest.client import OpenMeteoClient
from weather_ingest.job import PIPELINE, Config, WeatherJob
from weather_ingest.transform import transform

ARCHIVE = "fd-archive-test"
T0 = datetime(2027, 1, 1, 12, 5, tzinfo=UTC)  # a run at 12:05 → last complete hour is 11:00
H = timedelta(hours=1)


class FakeApi:
    """Open-Meteo stand-in: builds a valid response for whatever window is requested, with injectable faults."""

    def __init__(self):
        self.calls: list[httpx.Request] = []
        self.statuses: list[int] = []  # status codes to return before succeeding
        self.headers: dict[str, str] = {}
        self.overrides: dict[tuple[str, str, str], object] = {}  # (city, "YYYY-MM-DDTHH:MM", field) → value
        self.drop_locations = 0
        self.swap_first_two = False

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.calls.append(request)
        if self.statuses:
            return httpx.Response(self.statuses.pop(0), headers=self.headers, text="upstream says no")
        p = request.url.params
        start = datetime.strptime(p["start_hour"], "%Y-%m-%dT%H:%M")
        end = datetime.strptime(p["end_hour"], "%Y-%m-%dT%H:%M")
        times = []
        t = start
        while t <= end:
            times.append(t.strftime("%Y-%m-%dT%H:%M"))
            t += H
        lats = [float(x) for x in p["latitude"].split(",")]
        lons = [float(x) for x in p["longitude"].split(",")]
        locations = []
        for city, lat, lon in zip(CITIES, lats, lons, strict=True):
            hourly = {"time": list(times), "temperature_2m": [27.5] * len(times),
                      "relative_humidity_2m": [60] * len(times), "precipitation": [0.0] * len(times),
                      "rain": [0.0] * len(times), "weather_code": [1] * len(times),
                      "wind_speed_10m": [12.0] * len(times)}
            for (c, ts, fld), value in self.overrides.items():
                if c == city.name and ts in times:
                    hourly[fld][times.index(ts)] = value
            locations.append({"latitude": lat + 0.02, "longitude": lon - 0.02, "hourly": hourly})
        if self.swap_first_two:
            locations[0], locations[1] = locations[1], locations[0]
        locations = locations[: len(locations) - self.drop_locations]
        return httpx.Response(200, json=locations)


class Env:
    def __init__(self, **cfg_overrides):
        self.api = FakeApi()
        self.bq = FakeBq()
        self.gcs = FakeGcs(ARCHIVE)
        self.now = T0
        self.sleeps: list[float] = []
        self.cfg = Config(project_id="p", archive_bucket=ARCHIVE, **cfg_overrides)

    def job(self, **cfg_overrides) -> WeatherJob:
        client = OpenMeteoClient(http=httpx.Client(transport=httpx.MockTransport(self.api.handler)),
                                 sleep=self.sleeps.append)
        return WeatherJob(replace(self.cfg, **cfg_overrides), self.bq, self.gcs, client, clock=lambda: self.now)

    def bronze(self):
        return self.bq.table("fd_bronze.weather_raw")

    def run_log(self):
        return self.bq.table("fd_ops.load_run_log")

    def rejects(self):
        return self.bq.table("fd_ops.rejected_records")


def bronze_keys(env):
    return [(r["city"], r["observed_hour"]) for r in env.bronze()]


# ---------------------------------------------------------------- incremental windows


def test_first_run_bootstraps_last_7_days():
    env = Env()
    result = env.job().run()
    assert result.status == "SUCCESS"
    assert result.window_end == datetime(2027, 1, 1, 11, tzinfo=UTC)
    assert result.window_start == result.window_end - 167 * H
    assert len(env.bronze()) == 7 * 168 == result.rows_loaded
    log_row = env.run_log()[-1]
    assert log_row["status"] == "SUCCESS" and log_row["pipeline"] == PIPELINE
    assert log_row["window_end"] == "2027-01-01T11:00:00+00:00"
    assert log_row["bytes_billed"] == 10 * 1024 * 1024  # the watermark query's cost is recorded
    assert env.bronze()[0]["_raw_uri"] == result.raw_uri
    assert result.raw_uri.removeprefix(f"gs://{ARCHIVE}/") in env.gcs.bucket(ARCHIVE).objects


def test_next_run_loads_only_new_hours():
    env = Env()
    env.job().run()
    env.now = T0 + 3 * H
    result = env.job().run()
    assert (result.window_start, result.window_end) == (datetime(2027, 1, 1, 12, tzinfo=UTC),
                                                        datetime(2027, 1, 1, 14, tzinfo=UTC))
    assert result.rows_loaded == 7 * 3
    keys = bronze_keys(env)
    assert len(keys) == len(set(keys)) == 7 * (168 + 3)


def test_rerun_in_same_hour_is_a_no_op():
    env = Env()
    env.job().run()
    result = env.job().run()
    assert result.status == "NO_NEW_DATA"
    assert len(env.bronze()) == 7 * 168
    assert len(env.run_log()) == 1
    assert len(env.api.calls) == 1


def test_gap_larger_than_max_backfill_is_capped_and_recorded():
    env = Env(bootstrap_hours=2, max_backfill_hours=24)
    env.job().run()
    env.now = T0 + 30 * H
    result = env.job().run()
    assert result.window_end - result.window_start == 23 * H
    assert "gap too large" in env.run_log()[-1]["error_message"]


# ---------------------------------------------------------------- idempotency


def test_crash_before_run_log_then_retry_does_not_duplicate():
    env = Env()
    env.bq.fail_next_load_on["load_run_log"] = ServiceUnavailable("bq blip")
    with pytest.raises(ServiceUnavailable):
        env.job().run()
    assert len(env.bronze()) == 7 * 168 and env.run_log() == []  # bronze loaded, watermark NOT moved
    env.now = T0 + timedelta(minutes=2)  # Cloud Run retries the job
    result = env.job().run()
    assert result.status == "SUCCESS"
    keys = bronze_keys(env)
    assert len(keys) == len(set(keys)) == 7 * 168  # the retried load reused the first job
    assert len(env.run_log()) == 1


def test_earlier_failed_load_job_is_retried_under_new_job_id():
    env = Env()
    env.bq.fail_job_on["weather_raw"] = BadRequest("load failed")
    with pytest.raises(BadRequest):
        env.job().run()
    assert env.bronze() == []
    result = env.job().run()  # same window → same job id exists but FAILED → retried as _retry1
    assert result.status == "SUCCESS"
    assert len(env.bronze()) == 7 * 168
    assert any(j.endswith("_retry1") for j in env.bq.jobs)


def test_backfill_same_window_twice_loads_once():
    env = Env()
    start, end = datetime(2026, 12, 30, 0, tzinfo=UTC), datetime(2026, 12, 30, 5, tzinfo=UTC)
    first = env.job(window_start=start, window_end=end, triggered_by="backfill").run()
    second = env.job(window_start=start, window_end=end, triggered_by="backfill").run()
    assert first.status == second.status == "SUCCESS" and first.run_id == second.run_id
    assert len(env.bronze()) == 7 * 6
    assert env.run_log()[0]["triggered_by"] == "backfill"


def test_backfill_window_must_be_in_the_past_and_bounded():
    env = Env()
    with pytest.raises(ValueError):
        env.job(window_start=T0 - 2 * H, window_end=T0 + H).run()  # ends in the future
    with pytest.raises(ValueError):
        env.job(window_start=T0 - 400 * H, window_end=T0 - 2 * H).run()  # > max_backfill_hours


# ---------------------------------------------------------------- data quality


def test_bad_values_are_rejected_with_reasons_and_run_is_partial():
    env = Env(bootstrap_hours=3)
    env.api.overrides[("Chennai", "2027-01-01T10:00", "temperature_2m")] = None
    env.api.overrides[("Delhi", "2027-01-01T11:00", "relative_humidity_2m")] = 140
    env.api.overrides[("Pune", "2027-01-01T09:00", "weather_code")] = 2.5
    result = env.job().run()
    assert result.status == "PARTIAL"
    assert (result.rows_read, result.rows_loaded, result.rows_rejected) == (21, 18, 3)
    codes = sorted((r["record_key"], r["error_code"]) for r in env.rejects())
    assert codes == [("Chennai|2027-01-01T10:00", "MISSING_FIELD"), ("Delhi|2027-01-01T11:00", "OUT_OF_RANGE"),
                     ("Pune|2027-01-01T09:00", "BAD_TYPE")]
    assert json.loads(env.rejects()[0]["raw_record"])["city"]
    env.now = T0 + H  # PARTIAL still advances the watermark
    assert env.job().run().window_start == datetime(2027, 1, 1, 12, tzinfo=UTC)


def test_all_rows_rejected_fails_and_same_window_is_retried():
    env = Env(bootstrap_hours=1)
    for city in CITIES:
        env.api.overrides[(city.name, "2027-01-01T11:00", "rain")] = -1.0
    failed = env.job().run()
    assert failed.status == "FAILED" and failed.rows_rejected == 7
    env.api.overrides.clear()
    env.now = T0 + timedelta(minutes=10)
    ok = env.job().run()
    assert ok.status == "SUCCESS" and ok.run_id == failed.run_id  # watermark did not move
    assert [r["status"] for r in env.run_log()] == ["FAILED", "SUCCESS"]
    assert len(env.rejects()) == 7  # the retry reused the rejects load, no duplicates


# ---------------------------------------------------------------- API failures


def test_transient_errors_are_retried_with_backoff():
    env = Env(bootstrap_hours=1)
    env.api.statuses = [503, 502]
    assert env.job().run().status == "SUCCESS"
    assert len(env.api.calls) == 3 and len(env.sleeps) == 2


def test_rate_limit_honours_retry_after():
    env = Env(bootstrap_hours=1)
    env.api.statuses = [429]
    env.api.headers = {"Retry-After": "7"}
    assert env.job().run().status == "SUCCESS"
    assert env.sleeps == [7.0]


def test_non_retryable_error_fails_fast_and_is_logged():
    env = Env(bootstrap_hours=1)
    env.api.statuses = [400]
    result = env.job().run()
    assert result.status == "FAILED" and "non-retryable HTTP 400" in result.detail
    assert len(env.api.calls) == 1 and env.sleeps == []
    assert env.run_log()[-1]["status"] == "FAILED" and env.bronze() == []


def test_gives_up_after_max_attempts():
    env = Env(bootstrap_hours=1)
    env.api.statuses = [503] * 5
    result = env.job().run()
    assert result.status == "FAILED" and "gave up after 5 attempts" in result.detail


def test_persistent_rate_limit_is_throttled_not_failed_and_retried_next_run():
    env = Env(bootstrap_hours=1)
    env.api.statuses = [429] * 5
    result = env.job().run()
    assert result.status == "THROTTLED" and "HTTP 429" in result.detail
    assert env.run_log()[-1]["status"] == "THROTTLED" and env.bronze() == []
    # the watermark did not move: the next run fetches the same window and loads it
    retry = env.job().run()
    assert retry.status == "SUCCESS" and retry.window_start == result.window_start
    assert len(env.bronze()) > 0


def test_a_final_5xx_after_429s_is_still_a_failure():
    env = Env(bootstrap_hours=1)
    env.api.statuses = [429, 429, 429, 429, 503]
    assert env.job().run().status == "FAILED"


def test_only_failed_runs_log_error_and_exit_nonzero():
    import logging

    from weather_ingest.main import outcome

    assert outcome("FAILED") == (logging.ERROR, 1)          # the FAILED alert matches severity>=ERROR
    assert outcome("THROTTLED") == (logging.WARNING, 0)     # no email, no Cloud Run retry; STALE covers >2 h
    for ok in ("SUCCESS", "PARTIAL", "NO_NEW_DATA"):
        assert outcome(ok) == (logging.INFO, 0)


@pytest.mark.parametrize("fault", ["drop_locations", "swap_first_two"])
def test_response_contract_violations_fail_the_run(fault):
    env = Env(bootstrap_hours=1)
    setattr(env.api, fault, 1 if fault == "drop_locations" else True)
    result = env.job().run()
    assert result.status == "FAILED" and "ContractError" in result.detail
    assert env.bronze() == []


# ---------------------------------------------------------------- transform + config units


def _one_city_body(times, **fields):
    hourly = {"time": times, "temperature_2m": [20.0] * len(times), "relative_humidity_2m": [50] * len(times),
              "precipitation": [0.0] * len(times), "rain": [0.0] * len(times), "weather_code": [0] * len(times),
              "wind_speed_10m": [5.0] * len(times), **fields}
    c = CITIES[0]
    return json.dumps({"latitude": c.latitude, "longitude": c.longitude, "hourly": hourly}).encode()


def test_transform_single_object_duplicates_and_out_of_window():
    start, end = datetime(2027, 1, 1, 0, tzinfo=UTC), datetime(2027, 1, 1, 1, tzinfo=UTC)
    body = _one_city_body(["2027-01-01T00:00", "2027-01-01T00:00", "2027-01-01T05:00"],
                          weather_code=[0, 0, True])
    out = transform(body, CITIES[:1], start, end)
    assert len(out.rows) == 1
    assert [r.error_code for r in out.rejects] == ["DUPLICATE_IN_RESPONSE", "OUT_OF_WINDOW"]


def test_config_from_env(monkeypatch):
    monkeypatch.setenv("GCP_PROJECT_ID", "p")
    monkeypatch.setenv("ARCHIVE_BUCKET", "b")
    monkeypatch.setenv("WINDOW_START", "2027-01-01T00:00Z")
    with pytest.raises(ValueError, match="both"):
        Config.from_env()
    monkeypatch.setenv("WINDOW_END", "2027-01-01T03:30Z")
    with pytest.raises(ValueError, match="on the hour"):
        Config.from_env()
    monkeypatch.setenv("WINDOW_END", "2027-01-01T03:00Z")
    cfg = Config.from_env()
    assert cfg.triggered_by == "backfill" and cfg.window_end == datetime(2027, 1, 1, 3, tzinfo=UTC)
