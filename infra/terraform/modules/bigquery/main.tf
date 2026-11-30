# =============================================================================
# MARINEFLOW — BigQuery Module
# infra/terraform/modules/bigquery/main.tf
# =============================================================================

# -----------------------------------------------------------------------------
# Datasets: Bronze / Silver / Gold (Medallion architecture)
# -----------------------------------------------------------------------------
resource "google_bigquery_dataset" "bronze" {
  dataset_id                  = "marineflow_bronze"
  friendly_name               = "MarineFlow — Bronze Layer"
  description                 = "Raw data archived by the Bronze Spark jobs, with no transformations applied"
  location                    = var.bq_location
  project                     = var.project_id
  default_table_expiration_ms = null # bronze data does not expire automatically

  labels = merge(var.labels, { layer = "bronze" })

  delete_contents_on_destroy = true # useful in dev for clean teardown
}

resource "google_bigquery_dataset" "silver" {
  dataset_id                  = "marineflow_silver"
  friendly_name               = "MarineFlow — Silver Layer"
  description                 = "Cleaned, deduplicated and geospatially enriched vessel data"
  location                    = var.bq_location
  project                     = var.project_id
  default_table_expiration_ms = null

  labels = merge(var.labels, { layer = "silver" })

  delete_contents_on_destroy = true
}

resource "google_bigquery_dataset" "gold" {
  dataset_id                  = "marineflow_gold"
  friendly_name               = "MarineFlow — Gold Layer"
  description                 = "Optimized analytical tables and dbt models"
  location                    = var.bq_location
  project                     = var.project_id
  default_table_expiration_ms = null

  labels = merge(var.labels, { layer = "gold" })

  delete_contents_on_destroy = true
}

# -----------------------------------------------------------------------------
# Lake tables: Delta Lake on GCS, read by BigQuery as BigLake tables
#
# The processing package writes the six tables in Delta format (design section
# 10, D1/D4). BigQuery reads each one through the Cloud resource connection
# below: the schema and the partitions come from the Delta log, and only files
# of committed versions are read, so half-written micro-batches and Spark's
# _temporary/ folders are never seen. No data is copied into BigQuery.
# -----------------------------------------------------------------------------
resource "google_bigquery_connection" "lake" {
  connection_id = "marineflow-lake"
  project       = var.project_id
  location      = var.bq_location
  friendly_name = "MarineFlow lake (Delta on GCS)"
  description   = "BigLake connection the Bronze and Silver Delta tables are read through"

  cloud_resource {}
}

# The connection reads the lake with its own service account, not the caller's credentials.
resource "google_storage_bucket_iam_member" "lake_reader" {
  bucket = local.lake_bucket
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_bigquery_connection.lake.cloud_resource[0].service_account_id}"
}

locals {
  lake_bucket = "${var.gcs_bucket}-${var.project_id}"

  lake_tables = {
    vessel_positions_raw = {
      dataset     = google_bigquery_dataset.bronze.dataset_id
      path        = "bronze/vessel_positions"
      layer       = "bronze"
      entity      = "vessel_positions"
      description = "Raw AIS position reports as Bronze accepted them (Delta, partitioned by partition_date and partition_hour)."
    }
    vessel_metadata_raw = {
      dataset     = google_bigquery_dataset.bronze.dataset_id
      path        = "bronze/vessel_metadata"
      layer       = "bronze"
      entity      = "vessel_metadata"
      description = "Raw ShipStaticData messages as Bronze accepted them (Delta, partitioned by partition_date)."
    }
    vessel_positions_rejected = {
      dataset     = google_bigquery_dataset.bronze.dataset_id
      path        = "bronze/vessel_positions_rejected"
      layer       = "bronze"
      entity      = "vessel_positions"
      description = "Position rows Bronze refused, with the reason in _reject_reason (Delta, partitioned by partition_date)."
    }
    vessel_metadata_rejected = {
      dataset     = google_bigquery_dataset.bronze.dataset_id
      path        = "bronze/vessel_metadata_rejected"
      layer       = "bronze"
      entity      = "vessel_metadata"
      description = "Metadata rows Bronze refused, with the reason in _reject_reason (Delta, partitioned by partition_date)."
    }
    vessel_positions_clean = {
      dataset     = google_bigquery_dataset.silver.dataset_id
      path        = "silver/vessel_positions"
      layer       = "silver"
      entity      = "vessel_positions"
      description = "Cleaned and enriched positions; dbt staging reads it (Delta, partitioned by partition_date)."
    }
    vessel_metadata = {
      dataset     = google_bigquery_dataset.silver.dataset_id
      path        = "silver/vessel_metadata"
      layer       = "silver"
      entity      = "vessel_metadata"
      description = "Cleaned static vessel data; dbt staging joins the latest row per MMSI (Delta, partitioned by partition_date)."
    }
  }
}

resource "google_bigquery_table" "lake" {
  for_each = local.lake_tables

  dataset_id          = each.value.dataset
  table_id            = each.key
  project             = var.project_id
  deletion_protection = false
  description         = each.value.description

  labels = merge(var.labels, { layer = each.value.layer, entity = each.value.entity, type = "biglake" })

  external_data_configuration {
    source_format = "DELTA_LAKE"
    autodetect    = true
    connection_id = google_bigquery_connection.lake.name
    source_uris   = ["gs://${local.lake_bucket}/${each.value.path}"]
  }

  depends_on = [google_storage_bucket_iam_member.lake_reader]
}

moved {
  from = google_bigquery_table.vessel_positions_raw
  to   = google_bigquery_table.lake["vessel_positions_raw"]
}

moved {
  from = google_bigquery_table.vessel_metadata_raw
  to   = google_bigquery_table.lake["vessel_metadata_raw"]
}

moved {
  from = google_bigquery_table.vessel_positions_rejected
  to   = google_bigquery_table.lake["vessel_positions_rejected"]
}

moved {
  from = google_bigquery_table.vessel_metadata_rejected
  to   = google_bigquery_table.lake["vessel_metadata_rejected"]
}

moved {
  from = google_bigquery_table.vessel_positions_clean
  to   = google_bigquery_table.lake["vessel_positions_clean"]
}

moved {
  from = google_bigquery_table.vessel_metadata
  to   = google_bigquery_table.lake["vessel_metadata"]
}
