variable "name" {
  description = "Application name."
  type        = string
}

variable "code_path" {
  description = "Local path of the application zip built by infra/artifacts/package_flink.sh."
  type        = string
}

variable "artifacts_bucket" {
  description = "Bucket for the application zip."
  type        = string
}

variable "artifacts_bucket_arn" {
  description = "ARN of the artifacts bucket."
  type        = string
}

variable "running" {
  description = "Start the application (billed per KPU-hour while running)."
  type        = bool
  default     = false
}

variable "parallelism" {
  description = "Job parallelism (KPUs = parallelism, plus one for orchestration)."
  type        = number
  default     = 1

  validation {
    condition     = var.parallelism >= 1 && var.parallelism <= 8
    error_message = "Parallelism between 1 and 8 for this project."
  }
}

variable "checkpoint_interval_ms" {
  description = "Checkpoint interval; exactly-once output becomes visible on each checkpoint."
  type        = number
  default     = 30000
}

variable "subnet_ids" {
  description = "Subnets for the application ENIs."
  type        = list(string)
}

variable "security_group_ids" {
  description = "Security groups for the application ENIs (Kafka client SG)."
  type        = list(string)
}

variable "bootstrap_servers" {
  description = "MSK IAM bootstrap string."
  type        = string
}

variable "msk_cluster_arn" {
  description = "MSK cluster ARN."
  type        = string
}

variable "topic_arn_prefix" {
  description = "From the msk module."
  type        = string
}

variable "group_arn_prefix" {
  description = "From the msk module."
  type        = string
}

variable "transactional_id_arn_prefix" {
  description = "From the msk module."
  type        = string
}

variable "topics" {
  description = "Topic names by role."
  type = object({
    raw       = string
    validated = string
    alerts    = string
    late      = string
    dlq       = string
  })
}

variable "group_id" {
  description = "Consumer group id, also the transactional id prefix."
  type        = string
  default     = "claims-rules"
}

variable "glue_registry_name" {
  description = "Glue Schema Registry name."
  type        = string
}

variable "schema_reader_statements" {
  description = "IAM statements to read the registry (schema_registry module)."
  type        = any
}

variable "delivery_guarantee" {
  description = "exactly-once (Kafka transactions) or at-least-once (dedup + MERGE downstream)."
  type        = string
  default     = "exactly-once"

  validation {
    condition     = contains(["exactly-once", "at-least-once"], var.delivery_guarantee)
    error_message = "exactly-once or at-least-once."
  }
}

variable "out_of_orderness_minutes" {
  description = "Watermark bound."
  type        = number
  default     = 60
}

variable "kafka_properties" {
  description = "Extra Kafka client properties for source and sinks."
  type        = map(string)
  default     = {}
}

variable "extra_job_properties" {
  description = "Extra job flags (name without -- => value); override the defaults."
  type        = map(string)
  default     = {}
}

variable "log_retention_days" {
  description = "CloudWatch log retention."
  type        = number
  default     = 14
}
