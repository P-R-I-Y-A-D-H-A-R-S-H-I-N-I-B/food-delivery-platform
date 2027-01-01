terraform {
  required_version = ">= 1.6"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = ">= 6.0, < 8.0"
    }
    random = {
      source  = "hashicorp/random"
      version = ">= 3.6, < 4.0"
    }
  }

  # State is local for now (terraform.tfstate, git-ignored).
  # To move it to a GCS bucket later: add a `backend "gcs"` block and run `terraform init -migrate-state`.
}

provider "google" {
  project = var.project_id
  region  = var.region

  # Labels added to every resource that supports them, so cost and cleanup can be filtered
  # in a GCP project that is shared with other work.
  default_labels = local.common_labels
}
