resource "google_storage_bucket" "aviation_lake" {
  name          = var.data_lake_bucket_name
  location      = var.region
  storage_class = "STANDARD"

  # Security best practices: block all accidental public internet access
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"

  # Dev/portfolio convenience: allows clean terraform destroy later.
  # NOTE: In real company production, companies set force_destroy = false to prevent data loss!
  force_destroy = true

  # FinOps best practice: auto-delete temporary Spark staging files
  lifecycle_rule {
    condition {
      age            = 7
      matches_prefix = ["temp/"]
    }
    action {
      type = "Delete"
    }
  }

  labels = {
    project     = "aviation-pipeline"
    environment = var.environment
    managed_by  = "terraform"
  }

  depends_on = [google_project_service.enabled_apis]
}