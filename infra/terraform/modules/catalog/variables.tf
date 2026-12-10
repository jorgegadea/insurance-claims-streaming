variable "name" {
  description = "Name prefix."
  type        = string
}

variable "database_name" {
  description = "Glue database name (underscores only)."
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

variable "tables" {
  description = "Delta table paths under the lake root to register."
  type        = list(string)
}

variable "results_bucket" {
  description = "Bucket for Athena results (prefix athena-results/, expired by lifecycle)."
  type        = string
}

variable "bytes_scanned_cutoff" {
  description = "Per-query scan cap in bytes (Athena bills per TB scanned)."
  type        = number
  default     = 1073741824 # 1 GiB
}
