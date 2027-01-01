# Food Delivery Data Platform (GCP)

An end-to-end data platform for a fictional food-delivery business. It ingests **five kinds of sources**
(file drops, API pull, webhooks, database CDC, real-time events), validates them, and models them
into bronze → silver → gold layers in BigQuery, with data-quality checks, monitoring and cost tracking.

> Status: Phase 1 (foundation) ✅ · Phase 2 (file-drop ingestion) ✅ · Phase 3 (weather API pull + payment webhooks) ✅ · Phase 4 (real-time stream) ✅ built, Dataflow job OFF · Phase 5 (database CDC) ✅ built, on demand (nothing running) · Phase 6 (gold models) next

## Architecture (target)

| Source | Example | Path |
|---|---|---|
| File drop | restaurant menus / partner files (CSV, JSON) | GCS `landing` → Eventarc → Cloud Run loader → BigQuery bronze |
| API pull | weather API | Cloud Scheduler → Cloud Run job → GCS `archive` → bronze |
| Webhook | payment events | Cloud Run endpoint → Pub/Sub → bronze |
| Database CDC | orders, customers, restaurants (Postgres) | Cloud SQL → Datastream → bronze |
| Event stream | rider GPS, app events | Pub/Sub → Dataflow (Beam) → bronze / silver |

Then: silver (typed, deduplicated, SCD Type 2) → gold (Dataform models joining all sources) → dashboard.

## Demo app (planned): UI reference

A public demo lets visitors send sample data and watch it flow, streaming vs batch, side by side.
Design mockups (sample numbers, not live data): [docs/ui/](docs/ui/README.md)

![Pipeline tracker mockup](docs/ui/screens/03-pipeline-tracker.png)

## Repo layout

```
terraform/      infrastructure as code (APIs, buckets, datasets, ops tables, service accounts, IAM)
  schemas/      BigQuery schemas for the ops tables
docs/           design notes and decisions
  ui/           demo app UI mockups (HTML) and screenshots
cdc/            Phase 5 app-database simulator, Datastream setup, silver views (sql/), DB-vs-BigQuery verify
.github/        CI (terraform fmt + validate)
```

## Phase 1: foundation

| Resource | Purpose |
|---|---|
| GCS `landing` / `archive` / `quarantine` / `temp` | file drop zone, immutable raw copy for replay, rejected files, Dataflow temp. Lifecycle rules control cost |
| BigQuery `fd_bronze` / `fd_silver` / `fd_gold` / `fd_ops` | medallion layers + pipeline metadata |
| `fd_ops.load_run_log` | one row per pipeline run: input, row counts, status, bytes billed (audit + idempotency) |
| `fd_ops.dq_results` | result of every data-quality check |
| `fd_ops.rejected_records` | invalid records with error code and original payload, so they can be replayed |
| Service accounts `fd-file-loader`, `fd-api-ingest`, `fd-dataflow` | one per component, access granted on specific buckets/datasets only |

All resources carry the labels `project=food-delivery-platform`, `env`, `managed_by=terraform`.

## Run it

```bash
source ../env.sh                       # personal GCP account + venv
cd terraform
cp terraform.tfvars.example terraform.tfvars   # set project_id
terraform init
terraform plan
terraform apply
terraform destroy                      # remove everything when not in use
```

## Phase 2: file-drop ingestion (batch)

```
partner uploads CSV/JSON ─► gs://fd-landing/incoming/menus/
                               │ object finalized
                               ▼
                           Eventarc ─► Cloud Run fd-file-loader (internal ingress, scales to zero)
                                          ├─ file checks: format, encoding, size, header  ─► quarantine
                                          ├─ row checks: required, format, enum, type, range, future ts, in-file dup
                                          ├─ valid rows    ─► fd_bronze.menus_raw   (BigQuery load job, free)
                                          ├─ invalid rows  ─► fd_ops.rejected_records (reason + raw row)
                                          ├─ one row       ─► fd_ops.load_run_log
                                          └─ file          ─► gs://fd-archive/... or gs://fd-quarantine/...
```

**Idempotency** (Eventarc is at-least-once; partners re-send files):
- the event must match the live object generation in landing, so redeliveries are ignored
- a manifest object per content checksum is created with `if_generation_match=0`; identical content is `SKIPPED_DUPLICATE`
- deterministic `run_id` and BigQuery `job_id`s per (object, generation): a retry after a crash gets 409 Conflict instead of appending rows twice
- every BigQuery write happens before the file leaves landing, so a failure always leaves something to retry

**Schema drift:** unknown columns are kept in `_extra_fields` (JSON) and noted in the run log, not dropped.

**Verified end to end (2026-12-11)**, session `e2e1`:

| file | status | read | loaded | rejected |
|---|---|---|---|---|
| partner_a_menus.csv (20% bad rows) | PARTIAL | 25 | 19 | 6 (BAD_TYPE 3, FUTURE_TIMESTAMP 1, INVALID_ENUM 1, DUPLICATE_IN_FILE 1) |
| partner_a_menus_RESENT.csv (same bytes) | SKIPPED_DUPLICATE | 0 | 0 | 0 |
| partner_b_menus.csv (missing column) | FAILED → quarantine | 0 | 0 | SCHEMA_MISMATCH |
| partner_c_menus.json | SUCCESS | 12 | 12 | 0 |

Try it:
```bash
source ../env.sh
python generators/menus.py --bad-pct 20 --format csv --upload --session-id mytest
```
Deploy a new version: `scripts/deploy_image.sh file-loader`. Tests: `pytest -q` (retry/crash idempotency with in-memory GCS/BigQuery fakes).

## Phase 3A: weather API pull (batch, incremental)

```
Cloud Scheduler (hourly, :05 UTC) ─► Cloud Run job fd-weather-ingest (runs, exits; no idle cost)
   ├─ window  = (watermark + 1h) … last complete hour     watermark = MAX(window_end) of OK runs in fd_ops.load_run_log
   ├─ Open-Meteo: 7 cities in ONE call; retries 429/5xx/timeouts with backoff + jitter, honours Retry-After
   ├─ raw JSON  ─► gs://fd-archive/weather/window_end_date=…/<start>_<end>_<sha>.json   (replay source)
   ├─ contract checks (location count/order, array lengths) ─► run FAILED, loudly
   ├─ row checks (null, type, range, duplicate hour, out-of-window) ─► fd_ops.rejected_records
   ├─ valid rows ─► fd_bronze.weather_raw   (partitioned by observed_hour, clustered by city)
   └─ one row   ─► fd_ops.load_run_log (with window_start / window_end)
```

**Incremental + idempotent:**
- missed runs are caught up automatically next hour (up to 7 days; a larger gap is logged as a WARNING and noted in the run log)
- `run_id` and every load `job_id` are derived from the window, so Cloud Run retries and double scheduler fires reuse the same load (409 Conflict) instead of appending twice
- the watermark only moves when the run-log row is written, after bronze, so a crash in between makes the retry redo the same window
- a load job that failed earlier (wrote nothing, load jobs are atomic) is retried under a new job id instead of blocking forever

**Alerts** (Cloud Monitoring → email), created before the job was scheduled:
weather run FAILED · weather STALE (no OK run for 2h) · file loader ERROR/5xx.

**Verified live (2027-01-01):**

| run | trigger | result |
|---|---|---|
| first run (bootstrap) | scheduler | SUCCESS: 7 days × 7 cities = 1,176 rows, 1,176 distinct (city, hour) |
| re-run in the same hour | manual | NO_NEW_DATA, nothing loaded |
| backfill 2026-12-28 00–05 UTC, 3 times | manual | loaded once (42 rows) |
| bad API URL | manual (alert test) | FAILED (HTTP 404, not retried), 1 run-log row across 3 attempts, alert email received |

The live test found a real bug: `get_job()` without the job's location returned 404 after a 409 Conflict.
It affected both services. Fixed, and the test fakes now require the location, like BigQuery does.

Run it by hand / backfill:
```bash
gcloud run jobs execute fd-weather-ingest --region us-central1 --wait
gcloud run jobs execute fd-weather-ingest --region us-central1 --wait \
  --update-env-vars WINDOW_START=2026-12-28T00:00Z,WINDOW_END=2026-12-28T05:00Z   # this execution only
```
Deploy a new version: `scripts/deploy_image.sh weather`.

## Phase 3B: payment webhooks (streaming)

```
payment provider ─► POST /webhooks/payments   Cloud Run fd-payments-webhook (public, scales 0–2)
                      ├─ body > 64 KB                         ─► 413
                      ├─ HMAC signature missing/wrong/stale   ─► 401  (nothing stored)
                      ├─ signed but invalid event             ─► 200 "rejected" + fd_ops.rejected_records
                      └─ valid ─► Pub/Sub fd-payments (ack) ─► 200 "accepted"      publish failed ─► 503, provider retries
                                     │ BigQuery subscription (no consumer code)
                                     ├─► fd_bronze.payments_raw     every delivery, duplicates included
                                     └─► fd-payments-dlq            after 5 failed writes, held 7 days
                      fd_silver.payments (view): one row per event_id, `deliveries` = how many times it arrived
```

**Security:** signature = HMAC-SHA256 over `"<timestamp>.<body>"` (header `X-FD-Signature: t=…,v1=…`),
5-minute replay window, constant-time compare, several secrets accepted at once for rotation.
The secret lives in Secret Manager; `scripts/create_webhook_secret.sh` generates it straight into Secret Manager,
so it is never printed, written to disk, or stored in Terraform state.

**No silent loss:** the webhook answers 2xx only after Pub/Sub acknowledged the event (or the reject was stored).
**Alerts:** webhook ERROR/5xx · dead letters present · subscription backlog > 15 min.

**Verified live (2027-01-01)**, `python generators/payments.py --count 10 --bad 7 --resend 3 --bad-signature 2`:

| sent | HTTP | stored |
|---|---|---|
| 10 valid | 200 accepted | bronze 13 rows (10 + 3 resends) → silver 10 rows, 3 with `deliveries = 2` |
| 3 resends of valid events | 200 accepted | deduplicated in silver |
| 7 invalid (one per fault type) | 200 rejected | 7 rows in `fd_ops.rejected_records` with reason codes |
| 2 forged signatures | 401 | nothing |
| 1 non-JSON message published straight to the topic | – | dead-lettered after 5 attempts with the error attached |

Accepted requests took 52 ms (p50); the first request after a cold start took 294 ms.

Try it:
```bash
python generators/payments.py --count 10 --bad 3 --resend 2 --session-id mytest
```
Deploy: `scripts/create_webhook_secret.sh` (once) → `scripts/deploy_image.sh payments-webhook`.

## Phase 4: real-time rider GPS stream (Apache Beam / Dataflow)

```
generator ─► Pub/Sub fd-rider-gps ─► fd-rider-gps-dataflow (subscription, keeps pings 1 day while the job is off)
                                        │
        Dataflow job (Beam, Streaming Engine, 1 worker), started/stopped on demand
          ├─ parse + validate ─────────────── invalid ─► fd_ops.rejected_records (reason code)
          ├─ dedup: Pub/Sub id_label + DeduplicatePerKey(event_id, 10 min)
          ├─► fd_bronze.rider_gps_raw         every unique ping, even very late ones (late_beyond_window = true)
          └─ 1-minute windows on DEVICE time per (session, rider)
               result at the watermark (ON_TIME) + updates for pings ≤ 10 min late (LATE, accumulating)
               ─► fd_silver.rider_minute_panes ─► view fd_silver.rider_minute (latest answer per minute)
          BigQuery rows that fail to insert ─► fd_ops.rejected_records (BQ_WRITE_FAILED)
```

**Cost: the Dataflow job is OFF by default.** Dataflow's *pause* exists only for batch jobs
([docs](https://docs.cloud.google.com/dataflow/docs/guides/pause-job)); a streaming job can only be drained or cancelled
([docs](https://docs.cloud.google.com/dataflow/docs/guides/stopping-a-pipeline)). So everything is deployed except the
job itself; the topic, subscription and tables cost nothing while idle.

```bash
scripts/dataflow_start.sh local      # free: DirectRunner on this laptop, real Pub/Sub + BigQuery, Ctrl-C to stop
scripts/dataflow_start.sh dataflow   # billed: asks you to type "start"; 1 worker; auto-cancels after MAX_HOURS (2)
scripts/dataflow_stop.sh             # drain: finish in-flight data, stop; unread pings wait in the subscription
python generators/rider_gps_generator.py --riders 3 --seconds 60 --duplicates 5 --late 3 --too-late 2 --bad 3 --session-id t1
```
Safety nets: refuses to start a second job · max 1 worker · auto-cancel after `MAX_HOURS` ·
alerts: **COST GUARD** (job running > 3 h), **LAGGING** (watermark > 10 min behind), **ERROR** logs.

**Tested without spending anything** (Beam `TestStream`, DirectRunner; own CI job):
duplicates dropped · invalid pings rejected with reasons · one row per rider-minute ·
a ping 5 min late updates its minute (ON_TIME → LATE pane) · a ping 20 min late stays in bronze only ·
two demo sessions never share a row. The tests were checked by breaking the code on purpose
(removing dedup, shrinking the lateness): each break made a test fail.

**Not verified yet (first real run):** the Dataflow launch itself, worker permissions on Pub/Sub/BigQuery,
the auto-cancel service option on a streaming job, and the real cost per hour.

## Phase 5: database change data capture (Cloud SQL Postgres → Datastream → BigQuery)

```
app database (Cloud SQL Postgres 16, schema app: customers, restaurants, orders; all with primary keys)
   │  logical decoding: publication fd_pub + replication slot fd_slot (pgoutput), user `datastream` (REPLICATION)
   ▼
Datastream stream: backfill existing rows, then every INSERT / UPDATE / DELETE
   │  TLS with the server certificate verified · only Datastream's static IPs are allow-listed
   ▼
fd_bronze.<app tables>  APPEND-ONLY: one row per change + datastream_metadata (change_type, source_timestamp, …)
   ├─► fd_silver.customers_scd2      SCD Type 2: valid_from / valid_to / is_current / is_deleted, email + phone hashed
   ├─► fd_silver.orders_current      latest version per order; hard-deleted orders disappear
   └─► fd_silver.restaurants_current
```

Append-only (not merge) on purpose: the full change history is what SCD Type 2 needs, and a row that is updated
three times keeps all three versions.

**Cost: nothing exists until a test.** A *stopped* Cloud SQL instance still bills its disk and idle public IP
(~$9/month), so the database and stream are created on demand and deleted afterwards. Always present (free):
password secrets (empty), IAM for the Datastream service agent, and the alerts.

```bash
scripts/cdc_up.sh     # billed: type "start"; instance → setup + seed → stream (backfill) → silver views (~15-25 min)
(cd cdc && python -m appdb.cli simulate --instance <printed connection name> --rounds 2)  # app activity
(cd cdc && python -m appdb.cli verify   --instance <...>)   # Postgres vs BigQuery, row for row; exit 1 on any diff
scripts/cdc_down.sh   # type "delete": stream, then instance, then password versions; checks nothing is left
```
The simulated app moves orders through PLACED → ACCEPTED → PICKED_UP → DELIVERED (or CANCELLED), moves 3
customers to a new address per round (the SCD2 case), changes an email, toggles a restaurant, adds orders and
hard-deletes a cancelled order (the "row vanished at the source" case).

Safety nets:
- **Plan gate:** the scripts apply a saved plan only if every change is a CDC resource. Drift anywhere else aborts.
- **Secrets:** passwords are generated per test, piped to Secret Manager on stdin (never on a command line, never
  in Terraform state), and destroyed on teardown.
- **Network:** the laptop connects through the Cloud SQL connector (IAM + TLS), so the laptop's IP is never allow-listed.
- **Alerts:** **COST GUARD** (instance up > 3 h), **DISK > 80%** (autoresize is off; a stalled replication slot
  keeps WAL until the disk fills), **Datastream ERROR** logs.
- **Teardown check:** `cdc_down.sh` reports success only after the live APIs list 0 instances and 0 streams.

**Tested without spending anything** (17 unit tests): setup SQL follows the Datastream Postgres guide; passwords that
could escape the SQL quotes are refused; every statement is parameterised; orders only move one step and finished
orders never change; the DB-vs-BigQuery comparison is exact to the microsecond and never prints raw email or phone;
the views render fully and refuse missing or ambiguous source tables. The tests were checked by breaking the code on
purpose (4 breaks, each made a test fail).

**Not verified yet (first real run):** the BigQuery table names Datastream uses with a single target dataset (the
views discover them instead of assuming), how backfill rows are ordered against later changes, whether append-only
mode avoids BigQuery CDC merge charges, and the real cost of one test.
