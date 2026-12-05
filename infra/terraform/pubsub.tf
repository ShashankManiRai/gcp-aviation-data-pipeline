# 1. The Doorbell (Pub/Sub Topic)
resource "google_pubsub_topic" "raw_file_arrivals" {
  name = "aviation-raw-file-arrivals"

  labels = {
    project     = "aviation-pipeline"
    environment = var.environment
    managed_by  = "terraform"
  }

  depends_on = [google_project_service.enabled_apis]
}

# 2. The Mailbox (Pull Subscription that Airflow reads from)
resource "google_pubsub_subscription" "raw_file_arrivals_sub" {
  name  = "aviation-raw-file-arrivals-sub"
  topic = google_pubsub_topic.raw_file_arrivals.id

  # Keep unread notifications for 24 hours; give Airflow 60s to acknowledge each message
  message_retention_duration = "86400s"
  ack_deadline_seconds       = 60

  labels = {
    project     = "aviation-pipeline"
    environment = var.environment
    managed_by  = "terraform"
  }
}

# 3. Look up Google's built-in Cloud Storage system agent so we can let it ring our doorbell
data "google_storage_project_service_account" "gcs_account" {
  depends_on = [google_project_service.enabled_apis]
}

# Give ONLY that GCS system agent permission to publish to this topic
resource "google_pubsub_topic_iam_member" "gcs_publisher" {
  topic  = google_pubsub_topic.raw_file_arrivals.id
  role   = "roles/pubsub.publisher"
  member = "serviceAccount:${data.google_storage_project_service_account.gcs_account.email_address}"
}

# 4. Wire the GCS Bucket -> Pub/Sub Topic!
resource "google_storage_notification" "raw_arrival_notification" {
  bucket         = google_storage_bucket.aviation_lake.name
  payload_format = "JSON_API_V1"
  topic          = google_pubsub_topic.raw_file_arrivals.id
  event_types    = ["OBJECT_FINALIZE"]

  # Think! We ONLY want the doorbell to ring for raw files in "bronze/", NOT temp Spark files in "temp/"!
  object_name_prefix = "bronze/"

  # GCS must have publisher permission BEFORE the notification wire can be attached
  depends_on = [google_pubsub_topic_iam_member.gcs_publisher]
}