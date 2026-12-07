variable "project_id" {
  description = "GCP Project ID for the aviation data pipeline"
  type        = string
}

variable "region" {
  description = "Primary GCP region (us-central1 for Always Free GCS + BigQuery co-location)"
  type        = string
  default     = "us-central1"
}

variable "environment" {
  description = "Deployment environment label (dev, staging, prod)"
  type        = string
  default     = "dev"
}

variable "data_lake_bucket_name" {
  description = "Globally unique GCS bucket name for the aviation data lake"
  type        = string
}