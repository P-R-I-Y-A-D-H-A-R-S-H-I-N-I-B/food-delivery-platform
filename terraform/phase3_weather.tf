# Phase 3A: weather API pull (batch).
# Cloud Scheduler (hourly) → Cloud Run job → Open-Meteo API → raw JSON in GCS archive → fd_bronze.weather_raw
# Incremental: the watermark is MAX(window_end) of successful runs in fd_ops.load_run_log.

variable "weather_image" {
  type        = string
  default     = ""
  description = "Container image for the weather job (set by scripts/deploy_image.sh). Empty = don't deploy the job yet."
}

variable "weather_schedule" {
  type        = string
  default     = "5 * * * *"
  description = "Cron (UTC) for the weather pull. :05 so the previous hour is complete at the source."
}

locals {
  deploy_weather = var.weather_image != ""
}

resource "google_bigquery_table" "bronze_weather_raw" {
  dataset_id          = google_bigquery_dataset.layers["bronze"].dataset_id
  table_id            = "weather_raw"
  description         = "Hourly weather per city from Open-Meteo, append-only. Lineage via _run_id/_raw_uri. Manual backfills may repeat hours: silver keeps the latest _ingested_at."
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "observed_hour"
  }
  clustering = ["city"]

  schema = file("${path.module}/schemas/bronze_weather_raw.json")
}

resource "google_cloud_run_v2_job" "weather" {
  count = local.deploy_weather ? 1 : 0

  name                = "${var.name_prefix}-weather-ingest"
  location            = var.region
  deletion_protection = false

  lifecycle {
    precondition {
      condition     = var.alert_email != ""
      error_message = "Set alert_email in terraform.tfvars: the weather job is not deployed without its failure alerts."
    }
  }

  template {
    task_count = 1

    template {
      service_account = google_service_account.components["api-ingest"].email
      timeout         = "300s"
      max_retries     = 2 # safe: run_id and load job ids are derived from the window (idempotent)

      containers {
        image = var.weather_image

        resources {
          limits = {
            cpu    = "1"
            memory = "512Mi"
          }
        }

        env {
          name  = "GCP_PROJECT_ID"
          value = var.project_id
        }
        env {
          name  = "ARCHIVE_BUCKET"
          value = google_storage_bucket.zones["archive"].name
        }
      }
    }
  }

  depends_on = [
    google_bigquery_table.bronze_weather_raw,
    google_bigquery_table.load_run_log,
    google_bigquery_table.rejected_records,
    google_storage_bucket_iam_member.api_ingest_archive,
    google_bigquery_dataset_iam_member.writers,
  ]
}

# Scheduler identity: may only start this one job.
resource "google_service_account" "scheduler" {
  account_id   = "${var.name_prefix}-scheduler"
  display_name = "food-delivery scheduler"
  description  = "Cloud Scheduler identity that starts Cloud Run jobs."
}

resource "google_cloud_run_v2_job_iam_member" "scheduler_runs_weather" {
  count = local.deploy_weather ? 1 : 0

  name     = google_cloud_run_v2_job.weather[0].name
  location = var.region
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.scheduler.email}"
}

resource "google_cloud_scheduler_job" "weather_hourly" {
  count = local.deploy_weather ? 1 : 0

  name        = "${var.name_prefix}-weather-hourly"
  region      = var.region
  description = "Starts the weather pull job every hour."
  schedule    = var.weather_schedule
  time_zone   = "Etc/UTC"

  retry_config {
    retry_count = 2 # only retries *starting* the job; the job itself is idempotent
  }

  http_target {
    http_method = "POST"
    uri         = "https://run.googleapis.com/v2/projects/${var.project_id}/locations/${var.region}/jobs/${google_cloud_run_v2_job.weather[0].name}:run"

    oauth_token {
      service_account_email = google_service_account.scheduler.email
      scope                 = "https://www.googleapis.com/auth/cloud-platform"
    }
  }

  depends_on = [google_cloud_run_v2_job_iam_member.scheduler_runs_weather]
}

output "weather_job" {
  value = local.deploy_weather ? google_cloud_run_v2_job.weather[0].name : null
}
