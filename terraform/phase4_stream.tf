# Phase 4: real-time rider GPS stream.
# generator ─► Pub/Sub fd-rider-gps ─► subscription fd-rider-gps-dataflow ─► Dataflow (Beam) ─► bronze + silver
#
# COST: everything here is free while idle. The Dataflow job is NOT managed by Terraform: it is started and
# drained on demand with scripts/dataflow_start.sh / scripts/dataflow_stop.sh. (Dataflow "pause" is batch-only;
# a streaming job can only be drained or cancelled.)

locals {
  gps_topic        = "${var.name_prefix}-rider-gps"
  gps_subscription = "${var.name_prefix}-rider-gps-dataflow"
  gps_job_prefix   = "${var.name_prefix}-rider-gps"
}

resource "google_pubsub_topic" "rider_gps" {
  name = local.gps_topic
}

resource "google_pubsub_subscription" "rider_gps_dataflow" {
  name  = local.gps_subscription
  topic = google_pubsub_topic.rider_gps.id

  # 1 day: pings published while the job is off wait here for the next run. Pub/Sub only bills backlog storage
  # for subscriptions retaining > 1 day, so this costs nothing.
  message_retention_duration = "86400s"
  ack_deadline_seconds       = 60

  expiration_policy {
    ttl = "" # never expire while idle
  }
}

resource "google_pubsub_subscription_iam_member" "dataflow_reads_gps" {
  for_each = toset(["roles/pubsub.subscriber", "roles/pubsub.viewer"])

  subscription = google_pubsub_subscription.rider_gps_dataflow.id
  role         = each.value
  member       = "serviceAccount:${google_service_account.components["dataflow"].email}"
}

resource "google_bigquery_table" "bronze_rider_gps_raw" {
  dataset_id          = google_bigquery_dataset.layers["bronze"].dataset_id
  table_id            = "rider_gps_raw"
  description         = "Every unique rider GPS ping (dedup by event_id), including pings too late for the silver windows."
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "event_time"
  }
  clustering = ["demo_session_id", "rider_id"]

  # Phase 7: exact coordinates carry the precise_location policy tag (masked readers see ~1.1 km).
  schema = jsonencode([for c in jsondecode(file("${path.module}/schemas/bronze_rider_gps_raw.json")) :
    merge(c, { for k, v in { policyTags = { names = [google_data_catalog_policy_tag.pii["precise_location"].name] } } : k => v if contains(["lat", "lon"], c.name) })
  ])
}

resource "google_bigquery_table" "silver_rider_minute_panes" {
  dataset_id          = google_bigquery_dataset.layers["silver"].dataset_id
  table_id            = "rider_minute_panes"
  description         = "Per rider per minute (event time), one row per window pane: ON_TIME first, LATE updates after late pings."
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "window_start"
  }
  clustering = ["demo_session_id", "rider_id"]

  schema = jsonencode([for c in jsondecode(file("${path.module}/schemas/silver_rider_minute_panes.json")) :
    merge(c, { for k, v in { policyTags = { names = [google_data_catalog_policy_tag.pii["precise_location"].name] } } : k => v if contains(["last_lat", "last_lon"], c.name) })
  ])
}

resource "google_bigquery_table" "silver_rider_minute" {
  dataset_id          = google_bigquery_dataset.layers["silver"].dataset_id
  table_id            = "rider_minute"
  description         = "Latest pane per (session, rider, minute): the current best answer for each minute."
  deletion_protection = false

  view {
    use_legacy_sql = false
    query          = <<-SQL
      SELECT * EXCEPT (pane_index, emitted_at)
      FROM `${var.project_id}.${google_bigquery_table.silver_rider_minute_panes.dataset_id}.${google_bigquery_table.silver_rider_minute_panes.table_id}`
      QUALIFY ROW_NUMBER() OVER (
        PARTITION BY IFNULL(demo_session_id, ''), rider_id, window_start
        ORDER BY pane_index DESC, emitted_at DESC) = 1
    SQL
  }
}

output "rider_gps" {
  value = {
    topic        = google_pubsub_topic.rider_gps.name
    subscription = google_pubsub_subscription.rider_gps_dataflow.name
    job_prefix   = local.gps_job_prefix
  }
}
