# Phase 7: one Cloud Monitoring dashboard for the whole platform (free). Every chart uses a metric the platform
# already emits; the alert widgets show open/closed incidents for the alerts that page.
# The JSON is written in the API's normalized form (no zero positions, no empty lists, explicit targetAxis) so
# that a plan after apply shows no drift.

locals {
  charts = [
    {
      title  = "Dataform runs SUCCEEDED per day"
      filter = "resource.type=\"dataform.googleapis.com/Repository\" AND metric.type=\"logging.googleapis.com/user/${google_logging_metric.dataform_runs_ok.name}\""
      agg    = { alignmentPeriod = "86400s", perSeriesAligner = "ALIGN_SUM", crossSeriesReducer = "REDUCE_SUM" }
      plot   = "STACKED_BAR"
    },
    {
      title  = "Payments dead letters waiting"
      filter = "resource.type=\"pubsub_subscription\" AND resource.labels.subscription_id=\"${local.payments_dlq_hold}\" AND metric.type=\"pubsub.googleapis.com/subscription/num_undelivered_messages\""
      agg    = { alignmentPeriod = "300s", perSeriesAligner = "ALIGN_MAX", crossSeriesReducer = "REDUCE_MAX" }
      plot   = "LINE"
    },
    {
      title  = "Payments webhook requests by response class"
      filter = "resource.type=\"cloud_run_revision\" AND resource.labels.service_name=\"${local.payments_webhook}\" AND metric.type=\"run.googleapis.com/request_count\""
      agg    = { alignmentPeriod = "300s", perSeriesAligner = "ALIGN_SUM", crossSeriesReducer = "REDUCE_SUM", groupByFields = ["metric.label.\"response_code_class\""] }
      plot   = "STACKED_BAR"
    },
    {
      title  = "Weather runs THROTTLED (API quota, no email) per hour"
      filter = "resource.type=\"cloud_run_job\" AND metric.type=\"logging.googleapis.com/user/${google_logging_metric.weather_runs_throttled.name}\""
      agg    = { alignmentPeriod = "3600s", perSeriesAligner = "ALIGN_SUM", crossSeriesReducer = "REDUCE_SUM" }
      plot   = "STACKED_BAR"
    },
    {
      title  = "Weather runs OK per hour"
      filter = "resource.type=\"cloud_run_job\" AND metric.type=\"logging.googleapis.com/user/${google_logging_metric.weather_runs_ok.name}\""
      agg    = { alignmentPeriod = "3600s", perSeriesAligner = "ALIGN_SUM", crossSeriesReducer = "REDUCE_SUM" }
      plot   = "STACKED_BAR"
    },
  ]

  alert_widgets = [for w in [
    { title = "Dataform FAILED", name = one(google_monitoring_alert_policy.dataform_failed[*].name) },
    { title = "Dataform STALE", name = one(google_monitoring_alert_policy.dataform_stale[*].name) },
    { title = "Payments DLQ", name = one(google_monitoring_alert_policy.payments_dlq[*].name) },
    { title = "Weather STALE", name = one(google_monitoring_alert_policy.weather_stale[*].name) },
  ] : w if w.name != null]

  tiles = concat(
    [for i, c in local.charts : merge(
      { width = 24, height = 16 },
      i % 2 == 1 ? { xPos = 24 } : {},
      floor(i / 2) > 0 ? { yPos = floor(i / 2) * 16 } : {},
      { widget = { title = c.title, xyChart = { dataSets = [{
        plotType        = c.plot
        targetAxis      = "Y1"
        timeSeriesQuery = { timeSeriesFilter = { filter = c.filter, aggregation = c.agg } }
      }] } } }
    )],
    [for i, w in local.alert_widgets : merge(
      { width = 24, height = 8, yPos = ceil(length(local.charts) / 2) * 16 + floor(i / 2) * 8 },
      i % 2 == 1 ? { xPos = 24 } : {},
      { widget = { title = w.title, alertChart = { name = w.name } } }
    )]
  )
}

resource "google_monitoring_dashboard" "platform" {
  dashboard_json = jsonencode({
    displayName  = "fd food-delivery platform"
    mosaicLayout = { columns = 48, tiles = local.tiles }
  })
}
