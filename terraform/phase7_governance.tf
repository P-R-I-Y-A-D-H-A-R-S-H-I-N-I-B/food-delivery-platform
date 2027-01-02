# Phase 7: PII protection with BigQuery column-level security + dynamic data masking.
#
#   taxonomy fd-pii (us-central1)
#   ├─ contact            customer full_name / email / phone / address_line  (bronze CDC customers)
#   │     masked readers see SHA-256; raw only for fd-dataform, which builds the hashed silver table
#   └─ precise_location   rider lat / lon (bronze) and last_lat / last_lon (silver panes)
#         masked readers see coordinates cut to 2 decimals (~1.1 km); raw for var.pii_raw_readers only
#
# Who can see what (no other principal can read a tagged column at all):
#   Fine-Grained Reader (raw)  : fd-dataform on "contact"; var.pii_raw_readers on both (default: nobody)
#   Masked Reader              : var.pii_masked_readers on both (your account: see terraform.tfvars)
# Writes are not checked against policy tags for streaming/Storage Write API inserts (BigQuery docs, "Impact on
# writes"), so Dataflow and Datastream keep writing. Column-level security and dynamic masking are available
# with on-demand pricing (BigQuery editions feature table); policy tags and data policies add no charge here.

variable "pii_masked_readers" {
  description = "IAM members who may query PII columns and get masked values (e.g. [\"user:you@gmail.com\"])."
  type        = list(string)
  default     = []
}

variable "pii_raw_readers" {
  description = "IAM members who may read raw PII (break-glass). Pipelines that need raw values get their own grant below."
  type        = list(string)
  default     = []
}

resource "google_bigquery_dataset" "governance" {
  dataset_id  = "${var.name_prefix}_governance"
  location    = var.region
  description = "Masking routines for column-level data policies. Nothing else lives here."
}

# Custom masking routines may only use a short list of functions (ROUND is not on it), so the coordinate is cut
# to 2 decimals as text. Anything that is not a plain decimal (NaN, scientific notation such as 1.0E-5) masks to
# NULL: the rule fails closed, never open.
resource "google_bigquery_routine" "mask_coordinate" {
  dataset_id      = google_bigquery_dataset.governance.dataset_id
  routine_id      = "mask_coordinate"
  routine_type    = "SCALAR_FUNCTION"
  language        = "SQL"
  definition_body = "SAFE_CAST(REGEXP_EXTRACT(CAST(x AS STRING), r'^(-?[0-9]+(?:\\.[0-9]{1,2})?)[0-9]*$') AS FLOAT64)"
  return_type     = jsonencode({ typeKind = "FLOAT64" })

  data_governance_type = "DATA_MASKING"

  arguments {
    name      = "x"
    data_type = jsonencode({ typeKind = "FLOAT64" })
  }
}

resource "google_data_catalog_taxonomy" "pii" {
  display_name           = "${var.name_prefix}-pii"
  region                 = var.region
  description            = "Personal data in the food-delivery platform."
  activated_policy_types = ["FINE_GRAINED_ACCESS_CONTROL"]

  depends_on = [google_project_service.apis]
}

locals {
  pii_tags = {
    contact          = "Customer name, email, phone, address."
    precise_location = "Exact rider GPS coordinates."
  }
}

resource "google_data_catalog_policy_tag" "pii" {
  for_each     = local.pii_tags
  taxonomy     = google_data_catalog_taxonomy.pii.id
  display_name = each.key
  description  = each.value
}

resource "google_bigquery_datapolicy_data_policy" "contact_sha256" {
  location         = var.region
  data_policy_id   = "${var.name_prefix}_contact_sha256"
  policy_tag       = google_data_catalog_policy_tag.pii["contact"].name
  data_policy_type = "DATA_MASKING_POLICY"
  data_masking_policy {
    predefined_expression = "SHA256"
  }
}

resource "google_bigquery_datapolicy_data_policy" "location_coarse" {
  location         = var.region
  data_policy_id   = "${var.name_prefix}_location_coarse"
  policy_tag       = google_data_catalog_policy_tag.pii["precise_location"].name
  data_policy_type = "DATA_MASKING_POLICY"
  data_masking_policy {
    routine = google_bigquery_routine.mask_coordinate.id
  }
}

# ---- raw readers ----
resource "google_data_catalog_policy_tag_iam_member" "dataform_reads_contact" {
  policy_tag = google_data_catalog_policy_tag.pii["contact"].name
  role       = "roles/datacatalog.categoryFineGrainedReader"
  member     = google_service_account.dataform.member
}

resource "google_data_catalog_policy_tag_iam_member" "raw_readers" {
  for_each   = { for p in setproduct(keys(local.pii_tags), var.pii_raw_readers) : "${p[0]}/${p[1]}" => p }
  policy_tag = google_data_catalog_policy_tag.pii[each.value[0]].name
  role       = "roles/datacatalog.categoryFineGrainedReader"
  member     = each.value[1]
}

# ---- masked readers (granted on the data policy, not the project: least privilege per the docs) ----
locals {
  data_policies = {
    contact          = google_bigquery_datapolicy_data_policy.contact_sha256
    precise_location = google_bigquery_datapolicy_data_policy.location_coarse
  }
}

resource "google_bigquery_datapolicy_data_policy_iam_member" "masked_readers" {
  for_each       = { for p in setproduct(keys(local.pii_tags), var.pii_masked_readers) : "${p[0]}/${p[1]}" => p }
  project        = var.project_id
  location       = var.region
  data_policy_id = local.data_policies[each.value[0]].data_policy_id
  role           = "roles/bigquerydatapolicy.maskedReader"
  member         = each.value[1]
}

# ---- cost report (Phase 7): fd-dataform reads job metadata for fd_gold.bq_cost_daily ----
# roles/bigquery.resourceViewer carries bigquery.jobs.listAll (INFORMATION_SCHEMA.JOBS_BY_PROJECT); it grants no
# table data access.
resource "google_project_iam_member" "dataform_reads_job_metadata" {
  project = var.project_id
  role    = "roles/bigquery.resourceViewer"
  member  = google_service_account.dataform.member
}

output "pii_policy_tags" {
  description = "Policy tag resource names, used by cdc/appdb/cli.py protect to tag the Datastream customers table."
  value       = { for k, t in google_data_catalog_policy_tag.pii : k => t.name }
}
