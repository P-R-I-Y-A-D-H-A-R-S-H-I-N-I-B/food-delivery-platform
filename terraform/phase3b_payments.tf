# Phase 3B: payment webhooks (streaming).
# provider ─► Cloud Run fd-payments-webhook (public, HMAC-signed) ─► Pub/Sub fd-payments
#   ─► BigQuery subscription ─► fd_bronze.payments_raw ─► view fd_silver.payments (one row per event_id)
#   undeliverable messages ─► fd-payments-dlq (held 7 days, alerted)

variable "payments_webhook_image" {
  type        = string
  default     = ""
  description = "Container image for the payments webhook (set by scripts/deploy_image.sh). Empty = don't deploy it yet."
}

data "google_project" "this" {}

locals {
  deploy_payments    = var.payments_webhook_image != ""
  pubsub_agent       = "serviceAccount:service-${data.google_project.this.number}@gcp-sa-pubsub.iam.gserviceaccount.com"
  payments_topic     = "${var.name_prefix}-payments"
  payments_bq_sub    = "${var.name_prefix}-payments-to-bq"
  payments_dlq_hold  = "${var.name_prefix}-payments-dlq-hold"
  payments_webhook   = "${var.name_prefix}-payments-webhook"
  payments_secret_id = "${var.name_prefix}-payments-webhook-secret"
}

# ---- secret: the container only; the value is added by scripts/create_webhook_secret.sh (never in tf state) ----
resource "google_secret_manager_secret" "payments_webhook" {
  secret_id = local.payments_secret_id
  replication {
    auto {}
  }
}

# ---- bronze + silver ----
resource "google_bigquery_table" "bronze_payments_raw" {
  dataset_id          = google_bigquery_dataset.layers["bronze"].dataset_id
  table_id            = "payments_raw"
  description         = "Every accepted payment webhook delivery (duplicates included), written by the Pub/Sub BigQuery subscription."
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "publish_time"
  }
  clustering = ["demo_session_id", "event_type"]

  schema = file("${path.module}/schemas/bronze_payments_raw.json")
}

resource "google_bigquery_table" "silver_payments" {
  dataset_id          = google_bigquery_dataset.layers["silver"].dataset_id
  table_id            = "payments"
  description         = "Payment events, one row per event_id (first delivery wins). View for now; Dataform incremental model in Phase 6."
  deletion_protection = false

  view {
    use_legacy_sql = false
    query          = <<-SQL
      SELECT
        event_id, event_type, demo_session_id,
        SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%E*S%Ez', REPLACE(created_at, 'Z', '+00:00')) AS created_at,
        payment_id, order_id, amount_paise, amount_paise / 100 AS amount_inr, currency, method,
        publish_time AS received_at, message_id,
        COUNT(*) OVER (PARTITION BY event_id) AS deliveries
      FROM `${var.project_id}.${google_bigquery_table.bronze_payments_raw.dataset_id}.${google_bigquery_table.bronze_payments_raw.table_id}`
      QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY publish_time, message_id) = 1
    SQL
  }
}

# ---- Pub/Sub ----
resource "google_pubsub_topic" "payments" {
  name = local.payments_topic
}

resource "google_pubsub_topic" "payments_dlq" {
  name = "${local.payments_topic}-dlq"
}

resource "google_pubsub_subscription" "payments_dlq_hold" {
  name                       = local.payments_dlq_hold
  topic                      = google_pubsub_topic.payments_dlq.id
  message_retention_duration = "604800s" # keep dead letters 7 days for inspection / replay
  ack_deadline_seconds       = 60
  expiration_policy {
    ttl = "" # never expire
  }
}

resource "google_pubsub_subscription" "payments_to_bq" {
  name  = local.payments_bq_sub
  topic = google_pubsub_topic.payments.id

  bigquery_config {
    table            = "${var.project_id}.${google_bigquery_table.bronze_payments_raw.dataset_id}.${google_bigquery_table.bronze_payments_raw.table_id}"
    use_table_schema = true # JSON fields → columns by name
    write_metadata   = true # message_id, publish_time, attributes, subscription_name
  }

  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.payments_dlq.id
    max_delivery_attempts = 5
  }

  retry_policy {
    minimum_backoff = "10s"
    maximum_backoff = "600s"
  }

  expiration_policy {
    ttl = ""
  }

  depends_on = [
    google_bigquery_table_iam_member.pubsub_writes_payments,
    google_pubsub_topic_iam_member.pubsub_agent_dlq_publisher,
  ]
}

# Pub/Sub service agent: write the bronze table, forward dead letters
resource "google_bigquery_table_iam_member" "pubsub_writes_payments" {
  dataset_id = google_bigquery_table.bronze_payments_raw.dataset_id
  table_id   = google_bigquery_table.bronze_payments_raw.table_id
  role       = "roles/bigquery.dataEditor"
  member     = local.pubsub_agent
}

resource "google_pubsub_topic_iam_member" "pubsub_agent_dlq_publisher" {
  topic  = google_pubsub_topic.payments_dlq.id
  role   = "roles/pubsub.publisher"
  member = local.pubsub_agent
}

resource "google_pubsub_subscription_iam_member" "pubsub_agent_acks_source" {
  subscription = google_pubsub_subscription.payments_to_bq.id
  role         = "roles/pubsub.subscriber"
  member       = local.pubsub_agent
}

# ---- webhook service identity: publish to the topic, read the secret, write rejects ----
resource "google_service_account" "payments_webhook" {
  account_id   = local.payments_webhook
  display_name = "food-delivery payments webhook"
  description  = "Public webhook receiver: verifies signatures, publishes payment events, records rejects."
}

resource "google_pubsub_topic_iam_member" "webhook_publishes" {
  topic  = google_pubsub_topic.payments.id
  role   = "roles/pubsub.publisher"
  member = "serviceAccount:${google_service_account.payments_webhook.email}"
}

resource "google_secret_manager_secret_iam_member" "webhook_reads_secret" {
  secret_id = google_secret_manager_secret.payments_webhook.id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.payments_webhook.email}"
}

resource "google_bigquery_table_iam_member" "webhook_writes_rejects" {
  dataset_id = google_bigquery_table.rejected_records.dataset_id
  table_id   = google_bigquery_table.rejected_records.table_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.payments_webhook.email}"
}

# ---- the public endpoint ----
resource "google_cloud_run_v2_service" "payments_webhook" {
  count = local.deploy_payments ? 1 : 0

  name                = local.payments_webhook
  location            = var.region
  ingress             = "INGRESS_TRAFFIC_ALL" # a webhook must be reachable by the provider; auth = HMAC signature
  deletion_protection = false

  lifecycle {
    precondition {
      condition     = var.alert_email != ""
      error_message = "Set alert_email: the public webhook is not deployed without its alerts."
    }
  }

  template {
    service_account                  = google_service_account.payments_webhook.email
    timeout                          = "30s"
    max_instance_request_concurrency = 40

    scaling {
      min_instance_count = 0
      max_instance_count = 2 # caps cost if someone floods the public URL
    }

    containers {
      image = var.payments_webhook_image

      resources {
        limits = {
          cpu    = "1"
          memory = "512Mi"
        }
        cpu_idle = true
      }

      env {
        name  = "GCP_PROJECT_ID"
        value = var.project_id
      }
      env {
        name  = "PAYMENTS_TOPIC"
        value = google_pubsub_topic.payments.name
      }
      env {
        name = "WEBHOOK_SECRETS"
        value_source {
          secret_key_ref {
            secret  = google_secret_manager_secret.payments_webhook.secret_id
            version = "latest"
          }
        }
      }

      startup_probe {
        http_get {
          path = "/healthz"
        }
      }
    }
  }

  depends_on = [
    google_secret_manager_secret_iam_member.webhook_reads_secret,
    google_pubsub_topic_iam_member.webhook_publishes,
    google_bigquery_table_iam_member.webhook_writes_rejects,
  ]
}

resource "google_cloud_run_v2_service_iam_member" "payments_webhook_public" {
  count = local.deploy_payments ? 1 : 0

  name     = google_cloud_run_v2_service.payments_webhook[0].name
  location = var.region
  role     = "roles/run.invoker"
  member   = "allUsers"
}

output "payments_webhook_url" {
  value = local.deploy_payments ? "${google_cloud_run_v2_service.payments_webhook[0].uri}/webhooks/payments" : null
}
