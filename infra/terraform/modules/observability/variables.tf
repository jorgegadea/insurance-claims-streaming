variable "name" {
  description = "Name prefix."
  type        = string
}

variable "alert_emails" {
  description = "Emails subscribed to the alerts topic (each must confirm the subscription)."
  type        = list(string)
  default     = []
}

variable "flink_application_name" {
  description = "Managed Flink application (CloudWatch dimension Application)."
  type        = string
}

variable "msk_cluster_name" {
  description = "MSK cluster name (dimension Cluster Name)."
  type        = string
}

variable "consumer_group" {
  description = "Flink consumer group."
  type        = string
}

variable "raw_topic" {
  description = "Topic the job consumes."
  type        = string
}

variable "emr_application_id" {
  description = "EMR Serverless application id (failed runs are notified)."
  type        = string
}

variable "consumer_lag_threshold" {
  description = "Records behind on the raw topic before paging."
  type        = number
  default     = 50000
}

variable "dlq_rate_threshold_pct" {
  description = "Percent of records routed to the DLQ before paging."
  type        = number
  default     = 1
}

variable "late_events_per_min" {
  description = "Late events per minute before paging."
  type        = number
  default     = 50
}
