variable "name" {
  description = "Name prefix (ECR repo, ECS cluster, task family)."
  type        = string
}

variable "image_tag" {
  description = "Tag of the tools image in ECR (git sha; tags are immutable)."
  type        = string
}

variable "force_delete" {
  description = "Delete the ECR repo with its images on destroy (dev)."
  type        = bool
  default     = false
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

variable "topics" {
  description = "Every topic the tools create, produce to or verify."
  type        = list(string)
}

variable "glue_registry_name" {
  description = "Glue Schema Registry name."
  type        = string
}

variable "schema_reader_statements" {
  description = "IAM statements to read the registry (schema_registry module)."
  type        = any
}

variable "log_retention_days" {
  description = "CloudWatch log retention."
  type        = number
  default     = 14
}
