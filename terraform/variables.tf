variable "project_id" {
  description = "Project for the pipeline resources."
  type        = string
}

variable "location" {
  description = "BigQuery location."
  type        = string
  default     = "southamerica-east1"
}

variable "kms_key_name" {
  description = "CMEK for the streaming dataset and tables."
  type        = string
}

variable "raw_retention_days" {
  description = "Days of raw events kept. Backfills can only go this far back."
  type        = number
  default     = 400

  validation {
    condition     = var.raw_retention_days >= 30
    error_message = "Keep at least 30 days of raw events so late data and backfills remain possible."
  }
}

variable "max_backlog_minutes" {
  description = "Alert when the oldest unacknowledged message is older than this."
  type        = number
  default     = 5
}

variable "notification_channels" {
  description = "Monitoring notification channel ids for the backlog alert."
  type        = list(string)
  default     = []
}
