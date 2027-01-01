# Phase 5: database CDC. Cloud SQL Postgres (the "app" database) ─► Datastream ─► BigQuery (append-only history)
#
# ON DEMAND, owner decision 2027-01-02: a stopped Cloud SQL instance still bills disk + idle public IP (~$9/month),
# so nothing billable exists by default. scripts/cdc_up.sh creates everything for a test, scripts/cdc_down.sh
# removes it. The BigQuery tables Datastream wrote stay (history survives teardown).
#
#   cdc_enabled        = false  → only free resources (secret containers, IAM, alerts)
#   cdc_enabled        = true   → Cloud SQL instance + database (+ Datastream connection profiles)
#   cdc_stream_enabled = true   → Datastream stream RUNNING (needs the DB set up by scripts/cdc_setup.py first)
# Both are written to the git-ignored cdc.auto.tfvars by the scripts.

variable "cdc_enabled" {
  type    = bool
  default = false
}

variable "cdc_stream_enabled" {
  type    = bool
  default = false

  validation {
    condition     = !var.cdc_stream_enabled || var.cdc_enabled
    error_message = "cdc_stream_enabled needs cdc_enabled = true (use scripts/cdc_up.sh)."
  }
}

locals {
  cdc_db          = "fooddb"
  cdc_schema      = "app"
  cdc_tables      = ["customers", "restaurants", "orders"]
  cdc_publication = "fd_pub"
  cdc_slot        = "fd_slot"
  cdc_user        = "datastream"
  datastream_sa   = "serviceAccount:service-${data.google_project.this.number}@gcp-sa-datastream.iam.gserviceaccount.com"
}

# ---- always present, free: secret containers (values are added by cdc_setup.py, never in tf state) ----
resource "google_secret_manager_secret" "cdc" {
  for_each  = toset(["postgres", "datastream"])
  secret_id = "${var.name_prefix}-cdc-${each.key}-password"
  replication {
    auto {}
  }
}

resource "google_secret_manager_secret_iam_member" "datastream_reads_password" {
  secret_id = google_secret_manager_secret.cdc["datastream"].id
  role      = "roles/secretmanager.secretAccessor"
  member    = local.datastream_sa
}

resource "google_bigquery_dataset_iam_member" "datastream_writes_bronze" {
  dataset_id = google_bigquery_dataset.layers["bronze"].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = local.datastream_sa
}

# ---- on demand: Cloud SQL ----
# Instance names cannot be reused for about a week after deletion, so every `up` gets a fresh suffix.
resource "random_id" "cdc_instance" {
  count       = var.cdc_enabled ? 1 : 0
  byte_length = 3
}

data "google_datastream_static_ips" "region" {
  location = var.region
}

resource "google_sql_database_instance" "app" {
  count = var.cdc_enabled ? 1 : 0

  name                = "${var.name_prefix}-appdb-${random_id.cdc_instance[0].hex}"
  region              = var.region
  database_version    = "POSTGRES_16"
  deletion_protection = false # on-demand test DB with synthetic data; scripts/cdc_down.sh deletes it

  settings {
    edition           = "ENTERPRISE"
    tier              = "db-f1-micro" # smallest (shared core)
    availability_type = "ZONAL"
    disk_type         = "PD_SSD"
    disk_size         = 10
    disk_autoresize   = false # bounded cost; the disk alert warns before WAL can fill it
    activation_policy = "ALWAYS"

    deletion_protection_enabled = false

    database_flags {
      name  = "cloudsql.logical_decoding"
      value = "on"
    }

    backup_configuration {
      enabled = false # ephemeral; data is re-seeded by scripts/cdc_setup.py
    }

    ip_configuration {
      ipv4_enabled = true
      ssl_mode     = "ENCRYPTED_ONLY"
      # Only Datastream may connect over the network. Scripts connect through the Cloud SQL connector (IAM + TLS).
      dynamic "authorized_networks" {
        for_each = data.google_datastream_static_ips.region.static_ips
        content {
          name  = "datastream-${authorized_networks.key}"
          value = "${authorized_networks.value}/32"
        }
      }
    }

    user_labels = local.common_labels
  }
}

resource "google_sql_database" "app" {
  count    = var.cdc_enabled ? 1 : 0
  name     = local.cdc_db
  instance = google_sql_database_instance.app[0].name
}

# ---- on demand: Datastream ----
resource "google_datastream_connection_profile" "appdb" {
  count = var.cdc_stream_enabled ? 1 : 0

  display_name          = "fd app database"
  location              = var.region
  connection_profile_id = "${var.name_prefix}-appdb-${random_id.cdc_instance[0].hex}"

  postgresql_profile {
    hostname                       = google_sql_database_instance.app[0].public_ip_address
    port                           = 5432
    username                       = local.cdc_user
    database                       = local.cdc_db
    secret_manager_stored_password = "${google_secret_manager_secret.cdc["datastream"].id}/versions/latest"

    ssl_config {
      server_verification { # encrypted AND the server certificate is verified
        ca_certificate = google_sql_database_instance.app[0].server_ca_cert[0].cert
      }
    }
  }

  # No private_connectivity / forward_ssh_connectivity block = Datastream's regional static public IPs
  # (the ones allow-listed on the instance above).

  lifecycle {
    precondition {
      condition     = var.alert_email != ""
      error_message = "Set alert_email: CDC is not deployed without its alerts."
    }
  }

  depends_on = [google_secret_manager_secret_iam_member.datastream_reads_password]
}

resource "google_datastream_connection_profile" "bigquery" {
  count = var.cdc_stream_enabled ? 1 : 0

  display_name          = "fd bigquery"
  location              = var.region
  connection_profile_id = "${var.name_prefix}-bigquery-${random_id.cdc_instance[0].hex}"
  bigquery_profile {}
}

resource "google_datastream_stream" "appdb" {
  count = var.cdc_stream_enabled ? 1 : 0

  display_name  = "fd app database to bronze"
  location      = var.region
  stream_id     = "${var.name_prefix}-appdb-${random_id.cdc_instance[0].hex}"
  desired_state = "RUNNING"

  source_config {
    source_connection_profile = google_datastream_connection_profile.appdb[0].id
    postgresql_source_config {
      publication      = local.cdc_publication
      replication_slot = local.cdc_slot
      include_objects {
        postgresql_schemas {
          schema = local.cdc_schema
          dynamic "postgresql_tables" {
            for_each = local.cdc_tables
            content {
              table = postgresql_tables.value
            }
          }
        }
      }
    }
  }

  destination_config {
    destination_connection_profile = google_datastream_connection_profile.bigquery[0].id
    bigquery_destination_config {
      data_freshness = "900s"
      single_target_dataset {
        dataset_id = "${var.project_id}:${google_bigquery_dataset.layers["bronze"].dataset_id}"
      }
      append_only {} # every change is a row → full history for SCD Type 2 (no in-place merge)
    }
  }

  backfill_all {} # existing rows first, then changes

  depends_on = [google_bigquery_dataset_iam_member.datastream_writes_bronze]
}

# ---- alerts (free; always present so they exist BEFORE the first `cdc_up`) ----
resource "google_monitoring_alert_policy" "cdc_cost_guard" {
  count = var.alert_email != "" ? 1 : 0

  display_name = "fd CDC COST GUARD: Cloud SQL app database up > 3h"
  combiner     = "OR"

  conditions {
    display_name = "Cloud SQL instance up for 3h"
    condition_threshold {
      filter          = "resource.type=\"cloudsql_database\" AND resource.labels.database_id=monitoring.regex.full_match(\"${var.project_id}:${var.name_prefix}-appdb-.*\") AND metric.type=\"cloudsql.googleapis.com/database/up\""
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "10800s"

      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }

  documentation {
    mime_type = "text/markdown"
    content   = "The on-demand CDC test database has been up for over 3 hours and is costing money. If the test is over, run `scripts/cdc_down.sh`."
  }

  notification_channels = local.alert_channels
}

resource "google_monitoring_alert_policy" "cdc_disk" {
  count = var.alert_email != "" ? 1 : 0

  display_name = "fd CDC Cloud SQL disk > 80% (WAL held by replication slot?)"
  combiner     = "OR"

  conditions {
    display_name = "disk utilization > 0.8"
    condition_threshold {
      filter          = "resource.type=\"cloudsql_database\" AND resource.labels.database_id=monitoring.regex.full_match(\"${var.project_id}:${var.name_prefix}-appdb-.*\") AND metric.type=\"cloudsql.googleapis.com/database/disk/utilization\""
      comparison      = "COMPARISON_GT"
      threshold_value = 0.8
      duration        = "300s"

      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }

  documentation {
    mime_type = "text/markdown"
    content   = "Disk autoresize is off on purpose. A paused or failed Datastream stream keeps its replication slot, and Postgres keeps WAL for it until the disk is full. Resume the stream or run `scripts/cdc_down.sh`."
  }

  notification_channels = local.alert_channels
}

resource "google_monitoring_alert_policy" "cdc_stream_errors" {
  count = var.alert_email != "" ? 1 : 0

  display_name = "fd CDC Datastream ERROR"
  combiner     = "OR"

  conditions {
    display_name = "ERROR log from a fd Datastream stream"
    condition_matched_log {
      filter = "resource.type=\"datastream.googleapis.com/Stream\" AND severity>=ERROR"
    }
  }

  alert_strategy {
    notification_rate_limit {
      period = "300s"
    }
    auto_close = "1800s"
  }

  documentation {
    mime_type = "text/markdown"
    content   = "Datastream logged an error (source unreachable, permission, unsupported change or BigQuery write failure). Changes are not reaching fd_bronze. Check the stream's Errors tab."
  }

  notification_channels = local.alert_channels
}

output "cdc" {
  value = var.cdc_enabled ? {
    instance        = google_sql_database_instance.app[0].name
    connection_name = google_sql_database_instance.app[0].connection_name
    stream          = var.cdc_stream_enabled ? google_datastream_stream.appdb[0].stream_id : null
  } : null
}
