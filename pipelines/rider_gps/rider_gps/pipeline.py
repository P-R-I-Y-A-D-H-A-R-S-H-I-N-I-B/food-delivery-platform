"""Streaming pipeline: rider GPS pings, Pub/Sub → Dataflow (Beam) → BigQuery bronze + silver.

  ReadFromPubSub ─► ParseGps ─┬─ rejects ───────────────────────────────► fd_ops.rejected_records
                              └─ valid, timestamped by device event_time
                                 └─ DeduplicatePerKey(event_id, 10 min)
                                    ├─► fd_bronze.rider_gps_raw          every unique ping
                                    └─ 1-min event-time windows per (session, rider):
                                       on-time pane + late panes (≤ 10 min late)
                                       ─► fd_silver.rider_minute_panes
  BigQuery rows that fail to insert ─► fd_ops.rejected_records (BQ_WRITE_FAILED)

Late data: a ping older than the window's allowed lateness is still in bronze (late_beyond_window = true) and
counted in the `late_beyond_window` metric; only the silver window ignores it.
Duplicates: publisher retries are dropped by Pub/Sub id_label on Dataflow, plus DeduplicatePerKey on event_id.
"""

from __future__ import annotations

import argparse
import logging
from datetime import UTC, datetime

import apache_beam as beam
from apache_beam.io.gcp.bigquery import BigQueryDisposition, WriteToBigQuery
from apache_beam.io.gcp.bigquery_tools import RetryStrategy
from apache_beam.io.gcp.pubsub import PubsubMessage, ReadFromPubSub
from apache_beam.metrics import Metrics
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.transforms import trigger
from apache_beam.transforms.deduplicate import DeduplicatePerKey
from apache_beam.transforms.window import FixedWindows, TimestampedValue
from apache_beam.utils.timestamp import Duration

from .events import ALLOWED_LATENESS_S, PIPELINE, haversine_km, parse

WINDOW_S = 60
DEDUP_S = 600
REJECTS = "rejects"


class ParseGps(beam.DoFn):
    def __init__(self, source_ref: str, job_name: str | None):
        self.source_ref = source_ref
        self.job_name = job_name
        self.valid = Metrics.counter(PIPELINE, "valid")
        self.rejected = Metrics.counter(PIPELINE, "rejected")
        self.late = Metrics.counter(PIPELINE, "late_beyond_window")

    def process(self, message, ts=beam.DoFn.TimestampParam):
        data = message.data if isinstance(message, PubsubMessage) else message
        result = parse(data, ts.micros / 1e6, self.source_ref, self.job_name)  # element timestamp = publish time
        if result.reject is not None:
            self.rejected.inc()
            yield beam.pvalue.TaggedOutput(REJECTS, result.reject)
            return
        self.valid.inc()
        if result.row["late_beyond_window"]:
            self.late.inc()
        row = {**result.row, "_ingested_at": datetime.now(UTC).isoformat()}
        yield TimestampedValue(row, result.event_time)  # from here on, time = device event time


class CountUnique(beam.DoFn):
    def __init__(self):
        self.unique = Metrics.counter(PIPELINE, "unique_after_dedup")

    def process(self, element):
        self.unique.inc()
        yield element


class MinuteStats(beam.CombineFn):
    """Per rider per minute: ping count, avg speed, distance along the ordered track, last known position."""

    def create_accumulator(self):
        return []

    def add_input(self, acc, row):
        acc.append((row["event_time"], row["lat"], row["lon"], row["speed_kmh"], row["status"], row["city"]))
        return acc

    def merge_accumulators(self, accs):
        return [p for acc in accs for p in acc]

    def extract_output(self, acc):
        points = sorted(acc)
        distance = sum(haversine_km(a[1], a[2], b[1], b[2]) for a, b in zip(points, points[1:], strict=False))
        last = points[-1]
        return {
            "pings": len(points),
            "avg_speed_kmh": round(sum(p[3] for p in points) / len(points), 2),
            "distance_km": round(distance, 4),
            "first_ping_at": points[0][0],
            "last_ping_at": last[0],
            "last_lat": last[1],
            "last_lon": last[2],
            "last_status": last[4],
            "city": last[5],
        }


class ToSilverRow(beam.DoFn):
    def process(self, kv, window=beam.DoFn.WindowParam, pane=beam.DoFn.PaneInfoParam):
        key, stats = kv
        session, rider = key.split("|", 1)
        yield {
            "window_start": window.start.to_utc_datetime().replace(tzinfo=UTC).isoformat(),
            "window_end": window.end.to_utc_datetime().replace(tzinfo=UTC).isoformat(),
            "demo_session_id": session or None,
            "rider_id": rider,
            **stats,
            "pane_timing": {0: "EARLY", 1: "ON_TIME", 2: "LATE"}.get(pane.timing, "UNKNOWN"),
            "pane_index": pane.index,
            "emitted_at": datetime.now(UTC).isoformat(),
        }


def transform(messages, source_ref: str, job_name: str | None = None) -> dict:
    """The pipeline logic without I/O, so it can be unit-tested with TestStream."""
    parsed = messages | "Parse" >> beam.ParDo(ParseGps(source_ref, job_name)).with_outputs(REJECTS, main="valid")
    unique = (
        parsed.valid
        | "KeyByEventId" >> beam.Map(lambda r: (r["event_id"], r))
        | "Dedup" >> DeduplicatePerKey(processing_time_duration=Duration(seconds=DEDUP_S))
        | "DropKey" >> beam.Values()
        | "CountUnique" >> beam.ParDo(CountUnique())
    )
    silver = (
        unique
        | "Window1m" >> beam.WindowInto(
            FixedWindows(WINDOW_S),
            trigger=trigger.AfterWatermark(late=trigger.AfterCount(1)),
            allowed_lateness=Duration(seconds=ALLOWED_LATENESS_S),
            accumulation_mode=trigger.AccumulationMode.ACCUMULATING,
        )
        | "KeyBySessionRider" >> beam.Map(lambda r: (f"{r['demo_session_id'] or ''}|{r['rider_id']}", r))
        | "MinuteStats" >> beam.CombinePerKey(MinuteStats())
        | "ToSilverRow" >> beam.ParDo(ToSilverRow())
    )
    return {"bronze": unique, "silver": silver, "rejects": parsed[REJECTS]}


def _bq_write(label: str, table: str):
    return label >> WriteToBigQuery(
        table,
        create_disposition=BigQueryDisposition.CREATE_NEVER,  # tables are owned by Terraform
        write_disposition=BigQueryDisposition.WRITE_APPEND,
        method=WriteToBigQuery.Method.STREAMING_INSERTS,
        insert_retry_strategy=RetryStrategy.RETRY_ON_TRANSIENT_ERROR,
    )


def _failed_to_reject(job_name):
    def convert(failed):
        destination, row, errors = failed
        return {
            "rejected_at": datetime.now(UTC).isoformat(), "run_id": job_name,
            "demo_session_id": row.get("demo_session_id"), "pipeline": PIPELINE,
            "source_ref": str(destination), "record_key": row.get("event_id") or row.get("rider_id"),
            "error_code": "BQ_WRITE_FAILED", "error_detail": str(errors)[:1000], "raw_record": str(row)[:10000],
        }

    return convert


def run(argv=None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--subscription", required=True, help="projects/<p>/subscriptions/<s>")
    parser.add_argument("--bq_project", required=True)
    parser.add_argument("--bronze_table", default="fd_bronze.rider_gps_raw")
    parser.add_argument("--silver_table", default="fd_silver.rider_minute_panes")
    parser.add_argument("--rejects_table", default="fd_ops.rejected_records")
    args, beam_args = parser.parse_known_args(argv)

    options = PipelineOptions(beam_args, save_main_session=False)
    options.view_as(StandardOptions).streaming = True
    runner = (options.view_as(StandardOptions).runner or "").lower()
    job_name = options.get_all_options().get("job_name")
    table = lambda name: f"{args.bq_project}:{name}"  # noqa: E731

    p = beam.Pipeline(options=options)
    messages = p | "ReadPubSub" >> ReadFromPubSub(
        subscription=args.subscription,
        with_attributes=True,
        id_label="event_id" if "dataflow" in runner else None,  # Dataflow-native dedup of publisher retries
    )
    outs = transform(messages, f"pubsub:{args.subscription}", job_name)
    bronze = outs["bronze"] | _bq_write("WriteBronze", table(args.bronze_table))
    silver = outs["silver"] | _bq_write("WriteSilver", table(args.silver_table))
    failed = (
        (bronze.failed_rows_with_errors, silver.failed_rows_with_errors)
        | "FailedRows" >> beam.Flatten()
        | "FailedToReject" >> beam.Map(_failed_to_reject(job_name))
    )
    all_rejects = (outs["rejects"], failed) | "AllRejects" >> beam.Flatten()
    all_rejects | _bq_write("WriteRejects", table(args.rejects_table))

    result = p.run()
    if "dataflow" in runner:
        # Streaming on Dataflow: submit and return; the job keeps running until drained (scripts/dataflow_stop.sh).
        logging.info("submitted Dataflow job %s", getattr(result, "job_id", lambda: "?")())
    else:
        result.wait_until_finish()  # local DirectRunner: runs in the foreground until Ctrl-C


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    run()
