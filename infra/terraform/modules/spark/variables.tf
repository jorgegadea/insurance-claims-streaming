variable "name" {
  description = "Application name prefix."
  type        = string
}

variable "release_label" {
  description = "EMR release: emr-spark-8.1.0 = Spark 4.1.1 + Delta 4.2.0 (matches local/CI)."
  type        = string
  default     = "emr-spark-8.1.0"
}

variable "artifacts_dir" {
  description = "Local dir with main.py, spark_jobs.zip, spark-kafka-msk.jar (package_spark.sh)."
  type        = string
}

variable "artifacts_bucket" {
  description = "Artifacts bucket name."
  type        = string
}

variable "artifacts_bucket_arn" {
  description = "Artifacts bucket ARN."
  type        = string
}

variable "lake_bucket_arn" {
  description = "Lake bucket ARN."
  type        = string
}

variable "lake_root" {
  description = "s3:// root of the lake."
  type        = string
}

variable "delta_jars" {
  description = "Delta jars shipped with the EMR release."
  type        = list(string)
  default = [
    "/usr/share/aws/delta/lib/delta-spark.jar",
    "/usr/share/aws/delta/lib/delta-storage.jar",
  ]
}

variable "commands" {
  description = "Entry point arguments: comma-separated spark_jobs commands, run in order."
  type        = list(string)
  default     = ["all,dq"]
}

variable "shuffle_partitions" {
  description = "spark.sql.shuffle.partitions (small data: keep it low)."
  type        = number
  default     = 8
}

variable "spark_conf" {
  description = "Worker sizing and other Spark settings for the job."
  type        = map(string)
  default = {
    "spark.driver.cores"                   = "2"
    "spark.driver.memory"                  = "4g"
    "spark.executor.cores"                 = "2"
    "spark.executor.memory"                = "4g"
    "spark.dynamicAllocation.maxExecutors" = "2"
  }
}

variable "max_vcpu" {
  description = "Hard cap on concurrent vCPU of the application."
  type        = string
  default     = "8 vCPU"
}

variable "max_memory" {
  description = "Hard cap on concurrent memory of the application."
  type        = string
  default     = "32 GB"
}

variable "subnet_ids" {
  description = "Subnets for job ENIs (must reach MSK and S3)."
  type        = list(string)
}

variable "security_group_ids" {
  description = "Security groups for job ENIs (Kafka client SG)."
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

variable "read_topics" {
  description = "Flink output topics the lake ingests."
  type        = list(string)
}

variable "schedule_enabled" {
  description = "Run the lake refresh on a schedule (each run is billed by vCPU/GB-hour)."
  type        = bool
  default     = false
}

variable "schedule_expression" {
  description = "EventBridge Scheduler expression."
  type        = string
  default     = "rate(1 hour)"
}
