output "data_lake_bucket" {
  description = "GCS Data Lake bucket name"
  value       = google_storage_bucket.aviation_lake.name
}

output "bigquery_datasets" {
  description = "Created BigQuery Medallion datasets"
  value       = [for ds in google_bigquery_dataset.medallion : ds.dataset_id]
}

output "pipeline_service_account_email" {
  description = "Email of the Airflow/Pipeline Service Account"
  value       = google_service_account.pipeline_sa.email
}

output "dataproc_service_account_email" {
  description = "Email of the Dataproc Serverless Worker Service Account"
  value       = google_service_account.dataproc_sa.email
}

output "pubsub_subscription_name" {
  description = "PUBSUB subscription name of the Dataproc Serverless Worker Service Account"
  value       = google_pubsub_subscription.raw_file_arrivals_sub.name
}