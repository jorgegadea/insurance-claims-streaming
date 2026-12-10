variable "region" {
  description = "AWS region. Check MSK Serverless and Managed Flink availability first."
  type        = string
  default     = "eu-west-1"
}

variable "azs" {
  description = "Two AZs of the region (MSK Serverless needs subnets in two)."
  type        = list(string)
  default     = ["eu-west-1a", "eu-west-1b"]

  validation {
    condition     = length(var.azs) >= 2
    error_message = "MSK Serverless needs subnets in at least two availability zones."
  }
}

variable "environment" {
  description = "Environment name (tags, resource names)."
  type        = string
  default     = "dev"
}

variable "runtime_enabled" {
  description = <<-EOT
    The billed layer: MSK Serverless, interface endpoints, Managed Flink app, EMR Serverless
    app, tools task, alarms. false = only storage, registry, catalog and budget remain
    (near-zero cost). Turn on for a demo, off afterwards (infra/README.md).
  EOT
  type        = bool
  default     = false
}

variable "flink_running" {
  description = "Start the Flink application (KPU-hours). Needs runtime_enabled."
  type        = bool
  default     = false
}

variable "lake_schedule_enabled" {
  description = "Hourly lake refresh on EMR Serverless. Needs runtime_enabled."
  type        = bool
  default     = false
}

variable "flink_parallelism" {
  description = "Flink parallelism (= KPUs, plus one for orchestration)."
  type        = number
  default     = 1
}

variable "delivery_guarantee" {
  description = "Flink sinks: exactly-once or at-least-once."
  type        = string
  default     = "exactly-once"
}

variable "image_tag" {
  description = "Tools image tag in ECR (scripts use the git sha)."
  type        = string
  default     = "dev"
}

variable "artifacts_dir" {
  description = "Output of infra/artifacts/package_*.sh (repo dist/aws)."
  type        = string
  default     = "../../../../dist/aws"
}

variable "alert_emails" {
  description = "Emails for CloudWatch alarms and failed lake runs."
  type        = list(string)
  default     = []
}

variable "budget_emails" {
  description = "Emails for the monthly budget alerts."
  type        = list(string)
}

variable "budget_monthly_usd" {
  description = "Monthly budget (USD)."
  type        = number
  default     = 25
}

variable "force_destroy" {
  description = "Let destroy delete non-empty buckets and the ECR repo (dev only)."
  type        = bool
  default     = true
}
