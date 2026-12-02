mock_provider "google" {}

variables {
  project_id   = "sandbox-project"
  kms_key_name = "projects/sandbox-project/locations/southamerica-east1/keyRings/kr/cryptoKeys/commerce-cmek"
}

run "subscription_has_dead_letter_and_retry" {
  command = plan
  assert {
    condition     = google_pubsub_subscription.ingest.dead_letter_policy[0].max_delivery_attempts == 10
    error_message = "Undeliverable messages must go to the dead-letter topic after 10 attempts."
  }
}

run "raw_events_are_partitioned_and_require_a_filter" {
  command = plan
  assert {
    condition     = google_bigquery_table.raw_events.time_partitioning[0].field == "event_ts" && google_bigquery_table.raw_events.require_partition_filter
    error_message = "Raw events must be partitioned by event_ts and require a partition filter."
  }
}

run "tables_use_cmek" {
  command = plan
  assert {
    condition     = google_bigquery_table.raw_events.encryption_configuration[0].kms_key_name == var.kms_key_name
    error_message = "Tables must be encrypted with the domain key."
  }
}

run "too_short_retention_is_rejected" {
  command = plan
  variables {
    raw_retention_days = 7
  }
  expect_failures = [var.raw_retention_days]
}
