# Food Delivery Data Platform (GCP)

An end-to-end data platform for a fictional food-delivery business. It ingests **five kinds of sources**
(file drops, API pull, webhooks, database CDC, real-time events), validates them, and models them
into bronze → silver → gold layers in BigQuery, with data-quality checks, monitoring and cost tracking.

> Status: Phase 1 (foundation) ✅ · Phase 2 (file-drop ingestion) ✅ · Phase 3 (API pull + webhooks) next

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
Deploy a new version: `scripts/deploy_image.sh file-loader`. Tests: `pytest -q` (45 tests, including retry/crash idempotency with in-memory GCS/BigQuery fakes).
