# Alerts: nothing in the pipelines may fail silently.
#   1. weather job logged an ERROR (run FAILED or crashed)
#   2. weather job has not finished OK for > 2 h (scheduler stopped, job stuck, image broken before logging…)
#   3. file loader logged an ERROR or returned 5xx (Eventarc would otherwise retry quietly for up to 24 h)

variable "alert_test_short_windows" {
  type        = bool
  default     = false
  description = "TEST ONLY (Phase 7 test-fire): shorten the weather and Dataform STALE windows so they fire within minutes. Set in a temporary alerttest.auto.tfvars, then delete it and re-apply."
}

variable "alert_email" {
  type        = string
  default     = ""
  description = "Email that receives pipeline alerts (keep it in the git-ignored terraform.tfvars)."
}

resource "google_monitoring_notification_channel" "email" {
  count = var.alert_email != "" ? 1 : 0

  display_name = "fd pipeline alerts"
  type         = "email"
  labels = {
    email_address = var.alert_email
  }
}

locals {
  alert_channels = google_monitoring_notification_channel.email[*].id
  weather_job    = "${var.name_prefix}-weather-ingest"
}

# ---- 1. weather run failed --------------------------------------------------------------------
resource "google_monitoring_alert_policy" "weather_failed" {
  count = local.deploy_weather && var.alert_email != "" ? 1 : 0

  display_name = "fd weather pull FAILED"
  combiner     = "OR"

  conditions {
    display_name = "ERROR log from ${local.weather_job}"
    condition_matched_log {
      filter = "resource.type=\"cloud_run_job\" AND resource.labels.job_name=\"${local.weather_job}\" AND severity>=ERROR"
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
    content   = <<-EOT
      The weather pull logged an ERROR. Check `jsonPayload.detail` in the job logs and the FAILED row in
      `fd_ops.load_run_log` (pipeline = 'api_pull.weather'). The watermark did not move, so the next hourly run
      retries the same window automatically once the cause is fixed.
    EOT
  }

  notification_channels = local.alert_channels
}

# ---- 2. weather data stale ---------------------------------------------------------------------
# Throttled runs (provider quota, HTTP 429) log WARNING, not ERROR, so they do not email; they are counted here
# and charted on the ops dashboard. A throttle lasting > 2 h still emails through the STALE alert below.
resource "google_logging_metric" "weather_runs_throttled" {
  name        = "fd_weather_runs_throttled"
  description = "Weather job runs that ended THROTTLED (HTTP 429 after all retries; next run back-fills)."
  filter      = "resource.type=\"cloud_run_job\" AND resource.labels.job_name=\"${local.weather_job}\" AND jsonPayload.event=\"weather_run_finished\" AND jsonPayload.status=\"THROTTLED\""
  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
  }
}

resource "google_logging_metric" "weather_runs_ok" {
  name        = "fd_weather_runs_ok"
  description = "Weather job runs that finished OK (SUCCESS, PARTIAL or NO_NEW_DATA)."
  filter      = "resource.type=\"cloud_run_job\" AND resource.labels.job_name=\"${local.weather_job}\" AND jsonPayload.event=\"weather_run_finished\" AND jsonPayload.status=(\"SUCCESS\" OR \"PARTIAL\" OR \"NO_NEW_DATA\")"

  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    unit        = "1"
  }
}

resource "google_monitoring_alert_policy" "weather_stale" {
  count = local.deploy_weather && var.alert_email != "" ? 1 : 0

  display_name = "fd weather pull STALE (no OK run for 2h)"
  combiner     = "OR"

  conditions {
    display_name = "no OK weather run for 2h10m"
    condition_absent {
      filter   = "resource.type=\"cloud_run_job\" AND metric.type=\"logging.googleapis.com/user/${google_logging_metric.weather_runs_ok.name}\""
      duration = var.alert_test_short_windows ? "1200s" : "7800s"

      aggregations {
        alignment_period     = "600s"
        per_series_aligner   = "ALIGN_SUM"
        cross_series_reducer = "REDUCE_SUM"
      }
    }
  }

  documentation {
    mime_type = "text/markdown"
    content   = "No successful weather run for over 2 hours. Check the Cloud Scheduler job `${var.name_prefix}-weather-hourly` (paused? failing to start?) and the job's executions."
  }

  notification_channels = local.alert_channels
}

# ---- 3. file loader errors ---------------------------------------------------------------------
resource "google_monitoring_alert_policy" "file_loader_errors" {
  count = local.deploy_file_loader && var.alert_email != "" ? 1 : 0

  display_name = "fd file loader ERROR / 5xx"
  combiner     = "OR"

  conditions {
    display_name = "ERROR log or 5xx from ${var.name_prefix}-file-loader"
    condition_matched_log {
      filter = "resource.type=\"cloud_run_revision\" AND resource.labels.service_name=\"${var.name_prefix}-file-loader\" AND (severity>=ERROR OR httpRequest.status>=500)"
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
    content   = "The file loader failed on an event. Eventarc retries for up to 24h; the file stays in the landing bucket until it succeeds. Check the service logs for the stack trace."
  }

  notification_channels = local.alert_channels
}

# ---- 4. payments webhook errors ----------------------------------------------------------------
resource "google_monitoring_alert_policy" "payments_webhook_errors" {
  count = local.deploy_payments && var.alert_email != "" ? 1 : 0

  display_name = "fd payments webhook ERROR / 5xx"
  combiner     = "OR"

  conditions {
    display_name = "ERROR log or 5xx from ${local.payments_webhook}"
    condition_matched_log {
      filter = "resource.type=\"cloud_run_revision\" AND resource.labels.service_name=\"${local.payments_webhook}\" AND (severity>=ERROR OR httpRequest.status>=500)"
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
    content   = "The payments webhook answered 5xx (publish to Pub/Sub or reject write failed). The provider will retry; check the service logs for the cause."
  }

  notification_channels = local.alert_channels
}

# ---- 5. dead letters present -------------------------------------------------------------------
resource "google_monitoring_alert_policy" "payments_dlq" {
  count = var.alert_email != "" ? 1 : 0

  display_name = "fd payments DEAD LETTERS present"
  combiner     = "OR"

  conditions {
    display_name = "messages waiting in ${local.payments_dlq_hold}"
    condition_threshold {
      filter          = "resource.type=\"pubsub_subscription\" AND resource.labels.subscription_id=\"${local.payments_dlq_hold}\" AND metric.type=\"pubsub.googleapis.com/subscription/num_undelivered_messages\""
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "0s"

      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }

  documentation {
    mime_type = "text/markdown"
    content   = "Payment events could not be written to BigQuery after 5 attempts and are held in `${local.payments_dlq_hold}` (7 days). Inspect with `gcloud pubsub subscriptions pull ${local.payments_dlq_hold} --limit 5` (without --auto-ack), fix the cause, then republish to `${local.payments_topic}`."
  }

  notification_channels = local.alert_channels
}

# ---- 6. BigQuery subscription stuck ------------------------------------------------------------
resource "google_monitoring_alert_policy" "payments_backlog" {
  count = var.alert_email != "" ? 1 : 0

  display_name = "fd payments → BigQuery BACKLOG (oldest message > 15 min)"
  combiner     = "OR"

  conditions {
    display_name = "oldest unacked message age on ${local.payments_bq_sub}"
    condition_threshold {
      filter          = "resource.type=\"pubsub_subscription\" AND resource.labels.subscription_id=\"${local.payments_bq_sub}\" AND metric.type=\"pubsub.googleapis.com/subscription/oldest_unacked_message_age\""
      comparison      = "COMPARISON_GT"
      threshold_value = 900
      duration        = "300s"

      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }

  documentation {
    mime_type = "text/markdown"
    content   = "Payment events are not reaching BigQuery (subscription `${local.payments_bq_sub}`). Check the subscription's error state in the console (permissions, schema mismatch)."
  }

  notification_channels = local.alert_channels
}

# ---- 7-9. Dataflow stream (only produce data while a job runs) --------------------------------
resource "google_monitoring_alert_policy" "dataflow_running_long" {
  count = var.alert_email != "" ? 1 : 0

  display_name = "fd Dataflow COST GUARD: rider-gps job running > 3h"
  combiner     = "OR"

  conditions {
    display_name = "job elapsed time > 3h"
    condition_threshold {
      filter          = "resource.type=\"dataflow_job\" AND resource.labels.job_name=monitoring.regex.full_match(\"${local.gps_job_prefix}.*\") AND metric.type=\"dataflow.googleapis.com/job/elapsed_time\""
      comparison      = "COMPARISON_GT"
      threshold_value = 10800
      duration        = "0s"

      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }

  documentation {
    mime_type = "text/markdown"
    content   = "A rider-gps Dataflow job has been running for over 3 hours and is costing money. If the test is over, run `scripts/dataflow_stop.sh`."
  }

  notification_channels = local.alert_channels
}

resource "google_monitoring_alert_policy" "dataflow_lagging" {
  count = var.alert_email != "" ? 1 : 0

  display_name = "fd Dataflow rider-gps LAGGING (watermark > 10 min behind)"
  combiner     = "OR"

  conditions {
    display_name = "data watermark age > 10 min for 10 min"
    condition_threshold {
      filter          = "resource.type=\"dataflow_job\" AND resource.labels.job_name=monitoring.regex.full_match(\"${local.gps_job_prefix}.*\") AND metric.type=\"dataflow.googleapis.com/job/data_watermark_age\""
      comparison      = "COMPARISON_GT"
      threshold_value = 600
      duration        = "600s"

      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }

  documentation {
    mime_type = "text/markdown"
    content   = "The rider-gps stream is falling behind (or a stage is stuck). Check the job graph in the Dataflow console for the slow step and worker logs for errors."
  }

  notification_channels = local.alert_channels
}

resource "google_monitoring_alert_policy" "dataflow_errors" {
  count = var.alert_email != "" ? 1 : 0

  display_name = "fd Dataflow rider-gps ERROR"
  combiner     = "OR"

  conditions {
    display_name = "ERROR log from a rider-gps job"
    condition_matched_log {
      filter = "resource.type=(\"dataflow_step\" OR \"dataflow_job\") AND resource.labels.job_name=~\"^${local.gps_job_prefix}\" AND severity>=ERROR"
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
    content   = "The rider-gps Dataflow job logged an ERROR. Check the job's worker logs; rows that BigQuery refused are in fd_ops.rejected_records (error_code BQ_WRITE_FAILED)."
  }

  notification_channels = local.alert_channels
}
