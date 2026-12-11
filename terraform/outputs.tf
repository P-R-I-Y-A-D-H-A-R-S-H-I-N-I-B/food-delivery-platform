output "buckets" {
  description = "Bucket name per storage zone."
  value       = { for k, b in google_storage_bucket.zones : k => b.name }
}

output "datasets" {
  description = "BigQuery dataset per layer."
  value       = { for k, d in google_bigquery_dataset.layers : k => d.dataset_id }
}

output "service_accounts" {
  description = "Service account email per component."
  value       = { for k, sa in google_service_account.components : k => sa.email }
}
