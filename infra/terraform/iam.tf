# ==============================================================================
# ROBOT #1: Pipeline Orchestrator (Used by Airflow + dbt + Local Ingestion)
# ==============================================================================
resource "google_service_account" "pipeline_sa" {
  account_id   = "aviation-pipeline-sa"
  display_name = "Aviation Pipeline Orchestrator SA"
  description  = "Least-privilege identity for Airflow, dbt, and ingestion"

  depends_on = [google_project_service.enabled_apis]
}

# Minimal project-level abilities (submit Dataproc jobs & run BigQuery queries)
resource "google_project_iam_member" "pipeline_project_roles" {
  for_each = toset([
    "roles/dataproc.editor",
    "roles/bigquery.jobUser",
  ])

  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.pipeline_sa.email}"
}

# Bucket-scoped access: ONLY our aviation lake bucket (NOT other buckets in the project!)
resource "google_storage_bucket_iam_member" "pipeline_lake_access" {
  bucket = google_storage_bucket.aviation_lake.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.pipeline_sa.email}"
}

# Dataset-scoped access: ONLY our 3 aviation BigQuery datasets
resource "google_bigquery_dataset_iam_member" "pipeline_bq_access" {
  for_each = local.bigquery_datasets

  dataset_id = google_bigquery_dataset.medallion[each.key].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.pipeline_sa.email}"
}

# Subscription-scoped access: ONLY read our single Pub/Sub mailbox
resource "google_pubsub_subscription_iam_member" "pipeline_pubsub_access" {
  for_each = toset([
    "roles/pubsub.subscriber",
    "roles/pubsub.viewer",
  ])

  subscription = google_pubsub_subscription.raw_file_arrivals_sub.id
  role         = each.value
  member       = "serviceAccount:${google_service_account.pipeline_sa.email}"
}

# ==============================================================================
# ROBOT #2: Dataproc Spark Worker (Prep-Cook — ONLY touches Lake & Bronze!)
# ==============================================================================
resource "google_service_account" "dataproc_sa" {
  # TODO #2A: Give this robot the account_id "aviation-dataproc-sa"
  account_id   = "aviation-dataproc-sa"
  display_name = "Aviation Dataproc Spark Worker SA"
  description  = "Least-privilege identity for Dataproc Serverless PySpark jobs"

  depends_on = [google_project_service.enabled_apis]
}

# Allow Pipeline Manager (Robot #1) to launch Spark jobs using Robot #2's badge
resource "google_service_account_iam_member" "pipeline_acts_as_dataproc" {
  service_account_id = google_service_account.dataproc_sa.name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.pipeline_sa.email}"
}

resource "google_project_iam_member" "dataproc_project_roles" {
  for_each = toset([
    "roles/dataproc.worker",
    "roles/bigquery.jobUser",
    "roles/logging.logWriter",
  ])

  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.dataproc_sa.email}"
}

resource "google_storage_bucket_iam_member" "dataproc_lake_access" {
  bucket = google_storage_bucket.aviation_lake.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.dataproc_sa.email}"
}

# Least privilege in action: Spark writes ONLY to Bronze, never Silver or Gold!
resource "google_bigquery_dataset_iam_member" "dataproc_bronze_access" {
  # TODO #2B: Put the exact Bronze dataset key inside the brackets (hint: "aviation_bronze")
  dataset_id = google_bigquery_dataset.medallion["aviation_bronze"].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.dataproc_sa.email}"
}