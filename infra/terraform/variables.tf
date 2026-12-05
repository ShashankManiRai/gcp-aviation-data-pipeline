variable "project_id" {
  description = "GCP Project ID for the aviation data pipeline"
  type        = string
}

variable "region" {
  description = "Primary GCP region (us-central1 for Always Free GCS + BigQuery co-location)"
  type        = string
  # TODO #2: Set our approved Always Free region as the default value (hint: "us-central1")
  default     = "us-central1"
}

variable "environment" {
  description = "Deployment environment label (dev, staging, prod)"
  type        = string
  default     = "dev"
}