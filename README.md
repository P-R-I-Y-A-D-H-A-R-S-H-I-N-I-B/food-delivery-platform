# Food Delivery Data Platform (GCP)

An end-to-end data platform for a fictional food-delivery business. It ingests **five kinds of sources**
(file drops, API pull, webhooks, database CDC, real-time events), validates them, and models them
into bronze → silver → gold layers in BigQuery, with data-quality checks, monitoring and cost tracking.

> Status: **Phase 1 (foundation)** in progress.

## Architecture (target)

| Source | Example | Path |
|---|---|---|
| File drop | restaurant menus / partner files (CSV, JSON) | GCS `landing` → Eventarc → Cloud Run loader → BigQuery bronze |
| API pull | weather API | Cloud Scheduler → Cloud Run job → GCS `archive` → bronze |
| Webhook | payment events | Cloud Run endpoint → Pub/Sub → bronze |
| Database CDC | orders, customers, restaurants (Postgres) | Cloud SQL → Datastream → bronze |
| Event stream | rider GPS, app events | Pub/Sub → Dataflow (Beam) → bronze / silver |

Then: silver (typed, deduplicated, SCD Type 2) → gold (Dataform models joining all sources) → dashboard.

## Repo layout

```
terraform/      infrastructure as code (APIs, buckets, datasets, ops tables, service accounts, IAM)
  schemas/      BigQuery schemas for the ops tables
docs/           design notes and decisions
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
