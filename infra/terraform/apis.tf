# Enable only the exact GCP APIs required by our aviation pipeline.
locals {
  required_apis = toset([
    "serviceusage.googleapis.com",
    "storage.googleapis.com",
    "bigquery.googleapis.com",
    "pubsub.googleapis.com",
    "iam.googleapis.com",
    "dataproc.googleapis.com",
  ])
}

resource "google_project_service" "enabled_apis" {
  for_each = local.required_apis

  project = var.project_id
  service = each.value

  # Industry best practice: never disable core APIs if you later run terraform destroy
  disable_on_destroy = false
}