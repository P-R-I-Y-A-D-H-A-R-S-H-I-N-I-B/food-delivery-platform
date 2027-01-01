# Alerts: nothing in the pipelines may fail silently.
#   1. weather job logged an ERROR (run FAILED or crashed)
#   2. weather job has not finished OK for > 2 h (scheduler stopped, job stuck, image broken before logging…)
#   3. file loader logged an ERROR or returned 5xx (Eventarc would otherwise retry quietly for up to 24 h)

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
      duration = "7800s"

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
