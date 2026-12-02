output "subscription" {
  value = google_pubsub_subscription.ingest.id
}

output "dataset" {
  value = "${var.project_id}:${google_bigquery_dataset.streaming.dataset_id}"
}

output "service_account" {
  value = google_service_account.pipeline.email
}
