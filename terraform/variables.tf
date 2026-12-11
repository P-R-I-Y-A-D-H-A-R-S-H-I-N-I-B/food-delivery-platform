variable "project_id" {
  description = "GCP project ID (not the name, not the number)."
  type        = string
}

variable "region" {
  description = "Region for every regional resource. BigQuery datasets and GCS buckets use the same location, so file loads stay in one place."
  type        = string
  default     = "us-central1"
}

variable "env" {
  description = "Environment label."
  type        = string
  default     = "dev"
}

variable "name_prefix" {
  description = "Prefix for every resource name; keeps this platform identifiable in a shared project."
  type        = string
  default     = "fd"
}

locals {
  common_labels = {
    project    = "food-delivery-platform"
    env        = var.env
    managed_by = "terraform"
  }

  # Bucket names are globally unique, so the project ID is included.
  bucket_suffix = var.project_id
}
