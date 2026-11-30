# =============================================================================
# MARINEFLOW — BigQuery Module: Outputs
# =============================================================================

# --- Dataset IDs ---

output "dataset_ids" {
  description = "Map of all dataset layer names to their BigQuery dataset IDs"
  value = {
    bronze = google_bigquery_dataset.bronze.dataset_id
    silver = google_bigquery_dataset.silver.dataset_id
    gold   = google_bigquery_dataset.gold.dataset_id
  }
}

output "bronze_dataset_id" {
  description = "BigQuery dataset ID for the Bronze layer"
  value       = google_bigquery_dataset.bronze.dataset_id
}

output "silver_dataset_id" {
  description = "BigQuery dataset ID for the Silver layer"
  value       = google_bigquery_dataset.silver.dataset_id
}

output "gold_dataset_id" {
  description = "BigQuery dataset ID for the Gold layer"
  value       = google_bigquery_dataset.gold.dataset_id
}

# --- Lake tables (Delta on GCS, read through the BigLake connection) ---

output "lake_table_ids" {
  description = "Fully qualified ID of every Bronze and Silver BigLake table, by table name"
  value       = { for name, table in google_bigquery_table.lake : name => "${var.project_id}.${table.dataset_id}.${table.table_id}" }
}

output "lake_connection_service_account" {
  description = "Service account the BigLake connection reads the lake bucket with"
  value       = google_bigquery_connection.lake.cloud_resource[0].service_account_id
}
