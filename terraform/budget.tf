# Project budget alert: the backstop that watches the WHOLE bill (every service), not only the pipelines the
# other alerts cover. GCP budgets only notify; they never stop or cap services.
#
# Gross cost: credit_types_treatment = EXCLUDE_ALL_CREDITS, so spend paid for by free-trial credits still
# counts. With credits included the net spend stays at 0 and the alert could never fire during the trial.
# The billing account bills in INR: 450 INR is about USD 5 (chosen 2027-01-02).

variable "billing_account_id" {
  description = "Billing account ID (XXXXXX-XXXXXX-XXXXXX), kept in the git-ignored terraform.tfvars. Empty = no budget."
  type        = string
  default     = ""
}

variable "monthly_budget_inr" {
  type    = number
  default = 450
}

# The Budget API needs a quota project: a separate provider alias keeps user_project_override off every other
# resource.
provider "google" {
  alias                 = "billing"
  project               = var.project_id
  region                = var.region
  billing_project       = var.project_id
  user_project_override = true
}

resource "google_billing_budget" "monthly" {
  count    = var.billing_account_id != "" ? 1 : 0
  provider = google.billing

  billing_account = var.billing_account_id
  display_name    = "${var.name_prefix} food-delivery platform monthly"

  budget_filter {
    projects               = ["projects/${data.google_project.this.number}"]
    credit_types_treatment = "EXCLUDE_ALL_CREDITS"
    calendar_period        = "MONTH"
  }

  amount {
    specified_amount {
      currency_code = "INR"
      units         = tostring(var.monthly_budget_inr)
    }
  }

  threshold_rules {
    threshold_percent = 0.5
  }
  threshold_rules {
    threshold_percent = 0.9
  }
  threshold_rules {
    threshold_percent = 1.0
  }
  threshold_rules {
    threshold_percent = 1.0
    spend_basis       = "FORECASTED_SPEND"
  }

  all_updates_rule {
    monitoring_notification_channels = local.alert_channels # the same email as every pipeline alert
    disable_default_iam_recipients   = false                # billing admins get the standard email too
  }

  depends_on = [google_project_service.apis]
}
