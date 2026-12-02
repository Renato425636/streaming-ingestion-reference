/**
 * Infrastructure for the streaming ingestion path.
 * Tables are owned here (the pipeline writes with CREATE_NEVER), so schema
 * changes go through review instead of being created by a running job.
 */

resource "google_service_account" "pipeline" {
  project      = var.project_id
  account_id   = "orders-ingest"
  display_name = "Orders streaming ingestion (Dataflow)"
}

resource "google_pubsub_topic" "orders" {
  project                    = var.project_id
  name                       = "orders-events"
  message_retention_duration = "604800s" # 7 days: lets us replay after an incident
}

resource "google_pubsub_topic" "orders_dead_letter" {
  project = var.project_id
  name    = "orders-events-dead-letter"
}

resource "google_pubsub_subscription" "ingest" {
  project              = var.project_id
  name                 = "orders-ingest"
  topic                = google_pubsub_topic.orders.id
  ack_deadline_seconds = 60

  # Messages Dataflow cannot even deliver (not contract violations, which the
  # pipeline routes itself) go to a dead-letter topic after 10 attempts.
  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.orders_dead_letter.id
    max_delivery_attempts = 10
  }

  retry_policy {
    minimum_backoff = "10s"
    maximum_backoff = "600s"
  }

  expiration_policy {
    ttl = "" # never expire
  }
}

resource "google_bigquery_dataset" "streaming" {
  project     = var.project_id
  dataset_id  = "streaming"
  location    = var.location
  description = "Raw order events, dead letters and near-real-time metrics."

  default_encryption_configuration {
    kms_key_name = var.kms_key_name
  }

  labels = { managed_by = "terraform", data_domain = "commerce" }
}

resource "google_bigquery_table" "raw_events" {
  project             = var.project_id
  dataset_id          = google_bigquery_dataset.streaming.dataset_id
  table_id            = "raw_order_events"
  description         = "Append-only order events. Immutable source of truth for batch reconciliation and backfills."
  deletion_protection = true

  time_partitioning {
    type          = "DAY"
    field         = "event_ts"
    expiration_ms = var.raw_retention_days * 86400000
  }
  require_partition_filter = true
  clustering               = ["order_id"]

  schema = jsonencode([
    { name = "event_id", type = "STRING", mode = "REQUIRED" },
    { name = "order_id", type = "STRING", mode = "REQUIRED" },
    { name = "customer_id", type = "STRING", mode = "REQUIRED" },
    { name = "state", type = "STRING", mode = "NULLABLE" },
    { name = "status", type = "STRING", mode = "REQUIRED" },
    { name = "total_brl", type = "NUMERIC", mode = "REQUIRED" },
    { name = "event_ts", type = "TIMESTAMP", mode = "REQUIRED" },
  ])

  encryption_configuration {
    kms_key_name = var.kms_key_name
  }
}

resource "google_bigquery_table" "dead_letter" {
  project             = var.project_id
  dataset_id          = google_bigquery_dataset.streaming.dataset_id
  table_id            = "order_events_dead_letter"
  description         = "Messages that broke the event contract, with the reason."
  deletion_protection = true

  time_partitioning {
    type          = "DAY"
    field         = "rejected_at"
    expiration_ms = 30 * 86400000
  }

  schema = jsonencode([
    { name = "payload", type = "STRING", mode = "REQUIRED" },
    { name = "error", type = "STRING", mode = "REQUIRED" },
    { name = "rejected_at", type = "TIMESTAMP", mode = "REQUIRED" },
  ])

  encryption_configuration {
    kms_key_name = var.kms_key_name
  }
}

resource "google_bigquery_table" "metrics" {
  project             = var.project_id
  dataset_id          = google_bigquery_dataset.streaming.dataset_id
  table_id            = "orders_per_5min"
  description         = "Orders and GMV per state per 5-minute event-time window. Later panes supersede earlier ones."
  deletion_protection = true

  time_partitioning {
    type  = "DAY"
    field = "window_start"
  }

  schema = jsonencode([
    { name = "window_start", type = "TIMESTAMP", mode = "REQUIRED" },
    { name = "state", type = "STRING", mode = "REQUIRED" },
    { name = "orders", type = "INTEGER", mode = "REQUIRED" },
    { name = "gmv_brl", type = "NUMERIC", mode = "REQUIRED" },
    { name = "pane", type = "STRING", mode = "REQUIRED" },
  ])

  encryption_configuration {
    kms_key_name = var.kms_key_name
  }
}

# Least privilege: the job may consume this subscription and write these tables only.
resource "google_pubsub_subscription_iam_member" "subscriber" {
  project      = var.project_id
  subscription = google_pubsub_subscription.ingest.name
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:${google_service_account.pipeline.email}"
}

resource "google_bigquery_dataset_iam_member" "writer" {
  project    = var.project_id
  dataset_id = google_bigquery_dataset.streaming.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.pipeline.email}"
}

resource "google_project_iam_member" "dataflow_worker" {
  project = var.project_id
  role    = "roles/dataflow.worker"
  member  = "serviceAccount:${google_service_account.pipeline.email}"
}

# Alert when the subscription falls behind: the freshness SLO is at risk.
resource "google_monitoring_alert_policy" "backlog" {
  project      = var.project_id
  display_name = "orders-ingest backlog older than ${var.max_backlog_minutes} min"
  combiner     = "OR"

  conditions {
    display_name = "Oldest unacked message age"
    condition_threshold {
      filter          = "resource.type = \"pubsub_subscription\" AND resource.labels.subscription_id = \"${google_pubsub_subscription.ingest.name}\" AND metric.type = \"pubsub.googleapis.com/subscription/oldest_unacked_message_age\""
      comparison      = "COMPARISON_GT"
      threshold_value = var.max_backlog_minutes * 60
      duration        = "300s"
      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }

  notification_channels = var.notification_channels
}
