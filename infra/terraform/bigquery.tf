locals {
  bigquery_datasets = {
    aviation_bronze = {
      friendly_name = "Aviation Bronze (Raw)"
      description   = "Raw OpenFlights tables landed from PySpark ingestion"
    }
    aviation_silver = {
      friendly_name = "Aviation Silver (Cleaned)"
      description   = "Cleaned, standardized, type-cast aviation staging models"
    }
    aviation_gold = {
      friendly_name = "Aviation Gold (KPIs)"
      description   = "KPIs, aggregated, enriched for dashboards"
    }
  }
}

resource "google_bigquery_dataset" "medallion" {
  for_each = local.bigquery_datasets

  dataset_id    = each.key
  friendly_name = each.value.friendly_name
  description   = each.value.description
  location      = var.region # Co-located in us-central1 with GCS (zero cross-region fees!)

  # Dev/portfolio setting: lets terraform destroy clean up cleanly. (Production = false!)
  delete_contents_on_destroy = true

  labels = {
    project     = "aviation-pipeline"
    environment = var.environment
    managed_by  = "terraform"
  }

  depends_on = [google_project_service.enabled_apis]
}