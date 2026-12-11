# One service account per component, each with only the access it needs
# (granted on the specific bucket/dataset, not project-wide, wherever possible).
locals {
  service_accounts = {
    file-loader = "Cloud Run service that validates and loads files dropped in the landing bucket."
    api-ingest  = "Cloud Run job that pulls external APIs and webhook receiver."
    dataflow    = "Dataflow worker for the streaming pipeline."
  }
}

resource "google_service_account" "components" {
  for_each = local.service_accounts

  account_id   = "${var.name_prefix}-${each.key}"
  display_name = "food-delivery ${each.key}"
  description  = each.value

  depends_on = [google_project_service.apis]
}

# Every component runs BigQuery load/query jobs.
resource "google_project_iam_member" "bq_job_user" {
  for_each = local.service_accounts

  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.components[each.key].email}"
}

# --- file-loader: read/move files across landing, archive, quarantine; write bronze + ops ---
resource "google_storage_bucket_iam_member" "file_loader_buckets" {
  for_each = toset(["landing", "archive", "quarantine"])

  bucket = google_storage_bucket.zones[each.key].name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.components["file-loader"].email}"
}

# --- api-ingest: write raw responses to archive; write bronze + ops ---
resource "google_storage_bucket_iam_member" "api_ingest_archive" {
  bucket = google_storage_bucket.zones["archive"].name
  role   = "roles/storage.objectCreator"
  member = "serviceAccount:${google_service_account.components["api-ingest"].email}"
}

# --- dataflow: worker role + temp bucket; writes bronze, silver, ops ---
resource "google_project_iam_member" "dataflow_worker" {
  project = var.project_id
  role    = "roles/dataflow.worker"
  member  = "serviceAccount:${google_service_account.components["dataflow"].email}"
}

resource "google_storage_bucket_iam_member" "dataflow_temp" {
  bucket = google_storage_bucket.zones["temp"].name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.components["dataflow"].email}"
}

# Dataset-level write access.
locals {
  dataset_writers = {
    "file-loader:bronze" = { sa = "file-loader", ds = "bronze" }
    "file-loader:ops"    = { sa = "file-loader", ds = "ops" }
    "api-ingest:bronze"  = { sa = "api-ingest", ds = "bronze" }
    "api-ingest:ops"     = { sa = "api-ingest", ds = "ops" }
    "dataflow:bronze"    = { sa = "dataflow", ds = "bronze" }
    "dataflow:silver"    = { sa = "dataflow", ds = "silver" }
    "dataflow:ops"       = { sa = "dataflow", ds = "ops" }
  }
}

resource "google_bigquery_dataset_iam_member" "writers" {
  for_each = local.dataset_writers

  dataset_id = google_bigquery_dataset.layers[each.value.ds].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.components[each.value.sa].email}"
}
