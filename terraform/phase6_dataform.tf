# Phase 6: Dataform builds silver cleanup + gold models from this GitHub repo (definitions/), daily.
#
#   dataform_enabled = false → only free pieces: assertions dataset, runner service account + IAM, empty token secret
#   dataform_enabled = true  → Dataform repository linked to GitHub, daily release (compile) + workflow (run) configs
# scripts/dataform_connect_github.sh stores the GitHub token and flips the flag (git-ignored dataform.auto.tfvars).
#
# Cost: Dataform itself is free; its BigQuery queries are billed (tiny here, inside the free query tier).

variable "dataform_enabled" {
  type    = bool
  default = false
}

variable "dataform_git_url" {
  type    = string
  default = "https://github.com/P-R-I-Y-A-D-H-A-R-S-H-I-N-I-B/food-delivery-platform.git"
}

variable "dataform_tags" {
  type        = list(string)
  default     = ["daily"]
  description = "Tags the scheduled run executes. Add \"orders\" after the first Phase 5 CDC test has created the CDC tables."
}

locals {
  dataform_agent = "serviceAccount:service-${data.google_project.this.number}@gcp-sa-dataform.iam.gserviceaccount.com"
  dataform_repo  = "${var.name_prefix}-food-delivery"
}

resource "google_bigquery_dataset" "assertions" {
  dataset_id                 = "${var.name_prefix}_assertions"
  location                   = var.region
  description                = "Dataform assertion views (data-quality checks on silver and gold)."
  labels                     = { layer = "dq" }
  delete_contents_on_destroy = true
}

# ---- the account that runs the SQL: reads bronze, writes silver/gold/assertions, appends to dq_results ----
resource "google_service_account" "dataform" {
  account_id   = "${var.name_prefix}-dataform"
  display_name = "food-delivery dataform"
  description  = "Runs the Dataform workflows (silver cleanup, gold models, reconciliation)."
}

resource "google_project_iam_member" "dataform_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = google_service_account.dataform.member
}

resource "google_bigquery_dataset_iam_member" "dataform_reads" {
  for_each   = toset(["bronze", "ops"])
  dataset_id = google_bigquery_dataset.layers[each.key].dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = google_service_account.dataform.member
}

resource "google_bigquery_dataset_iam_member" "dataform_writes" {
  for_each = {
    silver     = google_bigquery_dataset.layers["silver"].dataset_id
    gold       = google_bigquery_dataset.layers["gold"].dataset_id
    assertions = google_bigquery_dataset.assertions.dataset_id
  }
  dataset_id = each.value
  role       = "roles/bigquery.dataEditor"
  member     = google_service_account.dataform.member
}

# Only dq_results is writable in ops (the run log and rejects stay read-only for Dataform).
resource "google_bigquery_table_iam_member" "dataform_writes_dq_results" {
  dataset_id = google_bigquery_dataset.layers["ops"].dataset_id
  table_id   = "dq_results"
  role       = "roles/bigquery.dataEditor"
  member     = google_service_account.dataform.member
}

# ---- Dataform service agent: may act as the runner SA (strict act-as) and read the GitHub token ----
resource "google_project_service_identity" "dataform" {
  provider = google-beta
  service  = "dataform.googleapis.com"
}

resource "google_service_account_iam_member" "dataform_agent_acts_as_runner" {
  for_each           = toset(["roles/iam.serviceAccountUser", "roles/iam.serviceAccountTokenCreator"])
  service_account_id = google_service_account.dataform.name
  role               = each.value
  member             = local.dataform_agent
  depends_on         = [google_project_service_identity.dataform]
}

resource "google_secret_manager_secret" "dataform_github_token" {
  secret_id = "${var.name_prefix}-dataform-github-token"
  replication {
    auto {}
  }
}

resource "google_secret_manager_secret_iam_member" "dataform_agent_reads_token" {
  secret_id  = google_secret_manager_secret.dataform_github_token.id
  role       = "roles/secretmanager.secretAccessor"
  member     = local.dataform_agent
  depends_on = [google_project_service_identity.dataform]
}

# ---- repository + schedule (after the token exists) ----
resource "google_dataform_repository" "main" {
  count = var.dataform_enabled ? 1 : 0

  name            = local.dataform_repo
  region          = var.region
  display_name    = "food-delivery platform"
  service_account = google_service_account.dataform.email

  git_remote_settings {
    url                                 = var.dataform_git_url
    default_branch                      = "main"
    authentication_token_secret_version = "${google_secret_manager_secret.dataform_github_token.id}/versions/latest"
  }

  lifecycle {
    precondition {
      condition     = var.alert_email != ""
      error_message = "Set alert_email: Dataform is not scheduled without its alerts."
    }
  }

  depends_on = [
    google_secret_manager_secret_iam_member.dataform_agent_reads_token,
    google_service_account_iam_member.dataform_agent_acts_as_runner,
  ]
}

# Compile main at 01:00 IST; run at 02:30 IST (Dataform docs: keep >= 1 h between compilation and the run).
resource "google_dataform_repository_release_config" "main" {
  count    = var.dataform_enabled ? 1 : 0
  provider = google-beta

  repository    = google_dataform_repository.main[0].name
  region        = var.region
  name          = "main-daily"
  git_commitish = "main"
  cron_schedule = "0 1 * * *"
  time_zone     = "Asia/Kolkata"

  code_compilation_config {
    default_database = var.project_id
    default_location = var.region
    assertion_schema = google_bigquery_dataset.assertions.dataset_id
  }
}

resource "google_dataform_repository_workflow_config" "daily" {
  count    = var.dataform_enabled ? 1 : 0
  provider = google-beta

  repository     = google_dataform_repository.main[0].name
  region         = var.region
  name           = "daily"
  release_config = google_dataform_repository_release_config.main[0].id
  cron_schedule  = "30 2 * * *"
  time_zone      = "Asia/Kolkata"

  invocation_config {
    included_tags   = var.dataform_tags
    service_account = google_service_account.dataform.email
  }
}

# ---- alerts ----
resource "google_monitoring_alert_policy" "dataform_failed" {
  count = var.alert_email != "" ? 1 : 0

  display_name = "fd Dataform workflow FAILED / CANCELED"
  combiner     = "OR"

  conditions {
    display_name = "Dataform workflow invocation did not succeed"
    condition_matched_log {
      # Filter from the Dataform docs (monitor-runs), widened to CANCELED.
      filter = "resource.type=\"dataform.googleapis.com/Repository\" AND resource.labels.repository_id=\"${local.dataform_repo}\" AND jsonPayload.@type=\"type.googleapis.com/google.cloud.dataform.logging.v1.WorkflowInvocationCompletionLogEntry\" AND jsonPayload.terminalState=(\"FAILED\" OR \"CANCELED\")"
    }
  }

  alert_strategy {
    notification_rate_limit {
      period = "300s"
    }
    auto_close = "86400s"
  }

  documentation {
    mime_type = "text/markdown"
    content   = "A Dataform run failed: a model errored, an assertion found bad rows, or reconciliation found a mismatch (see fd_ops.dq_results). Gold is stale until it is fixed. Open Dataform → ${local.dataform_repo} → Workflow execution logs."
  }

  notification_channels = local.alert_channels
}

resource "google_logging_metric" "dataform_runs_ok" {
  name   = "${var.name_prefix}_dataform_runs_ok"
  filter = "resource.type=\"dataform.googleapis.com/Repository\" AND resource.labels.repository_id=\"${local.dataform_repo}\" AND jsonPayload.terminalState=\"SUCCEEDED\""
  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
  }
}

resource "google_monitoring_alert_policy" "dataform_stale" {
  count = var.dataform_enabled && var.alert_email != "" ? 1 : 0

  display_name = "fd Dataform STALE: no successful run for 25h"
  combiner     = "OR"

  # Absence conditions cap at 23h30m (API: "Durations longer than 23h30m are not supported"), which would
  # fire before every 24h daily run. Instead: count SUCCEEDED runs over a 25h window (the documented max
  # alignment period for threshold conditions) and treat missing data as firing.
  conditions {
    display_name = "fewer than 1 SUCCEEDED Dataform run in 25h"
    condition_threshold {
      filter                  = "resource.type=\"dataform.googleapis.com/Repository\" AND metric.type=\"logging.googleapis.com/user/${google_logging_metric.dataform_runs_ok.name}\""
      comparison              = "COMPARISON_LT"
      threshold_value         = 1
      duration                = "300s" # API: evaluation_missing_data needs a non-zero duration
      evaluation_missing_data = "EVALUATION_MISSING_DATA_ACTIVE"
      aggregations {
        alignment_period     = var.alert_test_short_windows ? "900s" : "90000s"
        per_series_aligner   = "ALIGN_SUM"
        cross_series_reducer = "REDUCE_SUM"
      }
    }
  }

  documentation {
    mime_type = "text/markdown"
    content   = "The daily Dataform run has not succeeded for over 25 hours (schedule disabled, compilation failing, GitHub token expired?). Gold tables are stale."
  }

  notification_channels = local.alert_channels
}
