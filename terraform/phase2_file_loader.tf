# Phase 2: file-drop ingestion (batch)
#   landing bucket --(object finalized)--> Eventarc --> Cloud Run fd-file-loader --> BigQuery bronze + ops

variable "file_loader_image" {
  description = "Container image for the file loader (set by scripts/deploy_image.sh). Empty = don't deploy the service yet."
  type        = string
  default     = ""
}

locals {
  deploy_file_loader = var.file_loader_image != ""
}

# ---------------------------------------------------------------- bronze table
resource "google_bigquery_table" "bronze_menus_raw" {
  dataset_id          = google_bigquery_dataset.layers["bronze"].dataset_id
  table_id            = "menus_raw"
  description         = "Validated menu rows from partner file drops, append-only, one row per file row. Lineage via _run_id/_source_file."
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "_ingested_at"
  }
  clustering = ["demo_session_id", "restaurant_id"]

  schema = file("${path.module}/schemas/bronze_menus_raw.json")
}

# ---------------------------------------------------------------- container registry
resource "google_artifact_registry_repository" "containers" {
  location      = var.region
  repository_id = "${var.name_prefix}-containers"
  format        = "DOCKER"
  description   = "Container images for food-delivery-platform services."

  # Keep the 3 most recent versions per image (current + 2 to roll back to); delete older ones after 7 days
  # so storage stays under the 0.5 GB Artifact Registry free tier.
  cleanup_policies {
    id     = "keep-recent"
    action = "KEEP"
    most_recent_versions {
      keep_count = 3
    }
  }
  cleanup_policies {
    id     = "delete-old"
    action = "DELETE"
    condition {
      older_than = "604800s" # 7 days
    }
  }

  depends_on = [google_project_service.apis]
}

# ---------------------------------------------------------------- Cloud Run service
resource "google_cloud_run_v2_service" "file_loader" {
  count = local.deploy_file_loader ? 1 : 0

  name                = "${var.name_prefix}-file-loader"
  location            = var.region
  ingress             = "INGRESS_TRAFFIC_INTERNAL_ONLY" # only reachable by Eventarc/Pub/Sub, not the internet
  deletion_protection = false

  template {
    service_account                  = google_service_account.components["file-loader"].email
    timeout                          = "300s"
    max_instance_request_concurrency = 4

    scaling {
      min_instance_count = 0 # scale to zero → no cost when idle
      max_instance_count = 3
    }

    containers {
      image = var.file_loader_image

      resources {
        limits = {
          cpu    = "1"
          memory = "512Mi"
        }
        cpu_idle = true # CPU only billed while handling a request
      }

      env {
        name  = "GCP_PROJECT_ID"
        value = var.project_id
      }
      env {
        name  = "ARCHIVE_BUCKET"
        value = google_storage_bucket.zones["archive"].name
      }
      env {
        name  = "QUARANTINE_BUCKET"
        value = google_storage_bucket.zones["quarantine"].name
      }

      startup_probe {
        http_get {
          path = "/healthz"
        }
      }
    }
  }

  depends_on = [
    google_bigquery_table.bronze_menus_raw,
    google_storage_bucket_iam_member.file_loader_buckets,
    google_bigquery_dataset_iam_member.writers,
  ]
}

# ---------------------------------------------------------------- Eventarc trigger
resource "google_service_account" "eventarc" {
  account_id   = "${var.name_prefix}-eventarc"
  display_name = "food-delivery eventarc trigger"
  description  = "Identity Eventarc uses to invoke Cloud Run services."
}

resource "google_project_iam_member" "eventarc_receiver" {
  project = var.project_id
  role    = "roles/eventarc.eventReceiver"
  member  = "serviceAccount:${google_service_account.eventarc.email}"
}

resource "google_cloud_run_v2_service_iam_member" "eventarc_invokes_file_loader" {
  count = local.deploy_file_loader ? 1 : 0

  name     = google_cloud_run_v2_service.file_loader[0].name
  location = var.region
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.eventarc.email}"
}

# Cloud Storage publishes the "object finalized" events to Pub/Sub on Eventarc's behalf.
data "google_storage_project_service_account" "gcs_agent" {
  depends_on = [google_project_service.apis]
}

resource "google_project_iam_member" "gcs_agent_pubsub_publisher" {
  project = var.project_id
  role    = "roles/pubsub.publisher"
  member  = "serviceAccount:${data.google_storage_project_service_account.gcs_agent.email_address}"
}

resource "google_eventarc_trigger" "landing_menus" {
  count = local.deploy_file_loader ? 1 : 0

  name            = "${var.name_prefix}-landing-file-finalized"
  location        = var.region
  service_account = google_service_account.eventarc.email

  matching_criteria {
    attribute = "type"
    value     = "google.cloud.storage.object.v1.finalized"
  }
  matching_criteria {
    attribute = "bucket"
    value     = google_storage_bucket.zones["landing"].name
  }

  destination {
    cloud_run_service {
      service = google_cloud_run_v2_service.file_loader[0].name
      region  = var.region
      path    = "/"
    }
  }

  depends_on = [
    google_project_iam_member.eventarc_receiver,
    google_project_iam_member.gcs_agent_pubsub_publisher,
    google_cloud_run_v2_service_iam_member.eventarc_invokes_file_loader,
  ]
}

output "file_loader_url" {
  value = local.deploy_file_loader ? google_cloud_run_v2_service.file_loader[0].uri : null
}

output "artifact_registry" {
  value = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.containers.repository_id}"
}

# ---------------------------------------------------------------- image builds (Cloud Build)
# Dedicated, least-privilege build identity instead of the default compute service account.
resource "google_service_account" "cloudbuild" {
  account_id   = "${var.name_prefix}-cloudbuild"
  display_name = "food-delivery cloud build"
  description  = "Builds container images and pushes them to fd-containers."
}

resource "google_storage_bucket" "build_staging" {
  name                        = "${var.name_prefix}-build-${local.bucket_suffix}"
  location                    = upper(var.region)
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true
  labels                      = { zone = "build-staging" }

  lifecycle_rule {
    condition {
      age = 7
    }
    action {
      type = "Delete"
    }
  }
}

resource "google_storage_bucket_iam_member" "cloudbuild_reads_source" {
  bucket = google_storage_bucket.build_staging.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.cloudbuild.email}"
}

resource "google_artifact_registry_repository_iam_member" "cloudbuild_pushes_images" {
  location   = google_artifact_registry_repository.containers.location
  repository = google_artifact_registry_repository.containers.name
  role       = "roles/artifactregistry.writer"
  member     = "serviceAccount:${google_service_account.cloudbuild.email}"
}

resource "google_project_iam_member" "cloudbuild_logs" {
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${google_service_account.cloudbuild.email}"
}
