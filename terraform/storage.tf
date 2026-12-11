# Cloud Storage zones
#   landing    : partners/vendors drop CSV/JSON files here (incoming/<source>/...)
#   archive    : immutable raw copy of every file and API response; source for replay/backfill
#   quarantine : files that failed validation, kept for inspection
#   temp       : Dataflow staging/temp files
locals {
  buckets = {
    landing = {
      purpose           = "landing"
      delete_after_days = 30 # anything left unprocessed in landing is cleaned up
      nearline_after    = null
      versioning        = false
    }
    archive = {
      purpose           = "archive"
      delete_after_days = null
      nearline_after    = 30   # older raw data moves to cheaper storage
      versioning        = true # protects the replay source against accidental overwrite
    }
    quarantine = {
      purpose           = "quarantine"
      delete_after_days = 60
      nearline_after    = null
      versioning        = false
    }
    temp = {
      purpose           = "dataflow-temp"
      delete_after_days = 7
      nearline_after    = null
      versioning        = false
    }
  }
}

resource "google_storage_bucket" "zones" {
  for_each = local.buckets

  name     = "${var.name_prefix}-${each.key}-${local.bucket_suffix}"
  location = upper(var.region)

  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"

  # Portfolio project: allow `terraform destroy` to remove buckets even when they contain objects.
  force_destroy = true

  labels = {
    zone = each.value.purpose
  }

  versioning {
    enabled = each.value.versioning
  }

  dynamic "lifecycle_rule" {
    for_each = each.value.delete_after_days == null ? [] : [each.value.delete_after_days]
    content {
      condition {
        age = lifecycle_rule.value
      }
      action {
        type = "Delete"
      }
    }
  }

  dynamic "lifecycle_rule" {
    for_each = each.value.nearline_after == null ? [] : [each.value.nearline_after]
    content {
      condition {
        age = lifecycle_rule.value
      }
      action {
        type          = "SetStorageClass"
        storage_class = "NEARLINE"
      }
    }
  }

  # Keep old object versions in the archive for 7 days only.
  dynamic "lifecycle_rule" {
    for_each = each.value.versioning ? [1] : []
    content {
      condition {
        days_since_noncurrent_time = 7
      }
      action {
        type = "Delete"
      }
    }
  }

  depends_on = [google_project_service.apis]
}
