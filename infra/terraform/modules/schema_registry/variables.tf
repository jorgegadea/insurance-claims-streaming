variable "registry_name" {
  description = "Glue registry name (the jobs' --glue-registry / GLUE_REGISTRY)."
  type        = string
}

variable "schemas" {
  description = "Schema name (<topic>-value) => path of the .avsc file."
  type        = map(string)
}
