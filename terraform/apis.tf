# Every API the platform needs across all phases. Enabling an API costs nothing;
# only resources that are created and used are billed.
locals {
  required_apis = [
    "iam.googleapis.com",
    "cloudresourcemanager.googleapis.com",
    "storage.googleapis.com",
    "bigquery.googleapis.com",
    "bigquerystorage.googleapis.com",
    "pubsub.googleapis.com",             # stream + webhook (phases 3-4)
    "run.googleapis.com",                # file loader, API ingest, webhook (phases 2-3)
    "eventarc.googleapis.com",           # GCS "file arrived" trigger (phase 2)
    "cloudscheduler.googleapis.com",     # API pull schedule (phase 3)
    "workflows.googleapis.com",          # batch orchestration (phase 6)
    "secretmanager.googleapis.com",      # API keys, webhook signing secret (phase 3)
    "artifactregistry.googleapis.com",   # container images (phase 2+)
    "cloudbuild.googleapis.com",         # build images (phase 2+)
    "dataflow.googleapis.com",           # streaming pipeline (phase 4)
    "compute.googleapis.com",            # required by Dataflow workers (phase 4)
    "sqladmin.googleapis.com",           # Cloud SQL Postgres source DB (phase 5)
    "datastream.googleapis.com",         # CDC (phase 5)
    "dataform.googleapis.com",           # silver -> gold models (phase 6)
    "datacatalog.googleapis.com",        # policy tags for column-level security (phase 7)
    "bigquerydatapolicy.googleapis.com", # dynamic data masking policies (phase 7)
    "billingbudgets.googleapis.com",     # project budget alert (phase 7)
    "monitoring.googleapis.com",
    "logging.googleapis.com",
  ]
}

resource "google_project_service" "apis" {
  for_each = toset(local.required_apis)

  service = each.value

  # Never disable APIs on destroy: the project is shared with other work.
  disable_on_destroy         = false
  disable_dependent_services = false
}
