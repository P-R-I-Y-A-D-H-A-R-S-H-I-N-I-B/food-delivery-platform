# Medallion layers + an ops dataset for pipeline metadata.
#   bronze : raw records as received (+ ingest metadata). Append-only.
#   silver : typed, validated, deduplicated, SCD2 history where needed.
#   gold   : business models/KPIs joining all sources (Dataform).
#   ops    : run log, data-quality results, rejected records.
locals {
  datasets = {
    bronze = "Raw records as received from every source, with ingest metadata. Append-only."
    silver = "Typed, validated and deduplicated records; SCD Type 2 history for dimensions."
    gold   = "Business models and KPIs joining all sources (built with Dataform)."
    ops    = "Pipeline metadata: run log, data-quality results, rejected records."
  }
}

resource "google_bigquery_dataset" "layers" {
  for_each = local.datasets

  dataset_id  = "${var.name_prefix}_${each.key}"
  location    = var.region
  description = each.value

  labels = {
    layer = each.key
  }

  # Portfolio project: allow `terraform destroy` to drop datasets that contain tables.
  delete_contents_on_destroy = true

  depends_on = [google_project_service.apis]
}

# ---------------------------------------------------------------------------
# ops tables: every pipeline in every phase writes to these.
# ---------------------------------------------------------------------------

# One row per pipeline run (file load, API pull, batch job, ...): the audit trail.
resource "google_bigquery_table" "load_run_log" {
  dataset_id          = google_bigquery_dataset.layers["ops"].dataset_id
  table_id            = "load_run_log"
  description         = "One row per pipeline run: what ran, on which input, how many rows, and the outcome."
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "started_at"
  }
  clustering = ["demo_session_id", "pipeline", "status"]

  schema = file("${path.module}/schemas/load_run_log.json")
}

# One row per data-quality check execution.
resource "google_bigquery_table" "dq_results" {
  dataset_id          = google_bigquery_dataset.layers["ops"].dataset_id
  table_id            = "dq_results"
  description         = "Result of every data-quality check (stream, batch, reconciliation, freshness)."
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "checked_at"
  }
  clustering = ["demo_session_id", "table_name", "status"]

  schema = file("${path.module}/schemas/dq_results.json")
}

# Records that failed validation, with the reason, for any source.
resource "google_bigquery_table" "rejected_records" {
  dataset_id          = google_bigquery_dataset.layers["ops"].dataset_id
  table_id            = "rejected_records"
  description         = "Records rejected by validation in any pipeline, with the error code and the original payload."
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "rejected_at"
  }
  clustering = ["demo_session_id", "pipeline", "error_code"]

  schema = file("${path.module}/schemas/rejected_records.json")
}
