variable "name" {
  description = "Name prefix for every resource."
  type        = string
}

variable "cidr_block" {
  description = "VPC CIDR."
  type        = string
  default     = "10.40.0.0/16"
}

variable "azs" {
  description = "Availability zones; MSK Serverless needs at least two subnets in different AZs."
  type        = list(string)

  validation {
    condition     = length(var.azs) >= 2
    error_message = "MSK Serverless needs subnets in at least two availability zones."
  }
}

variable "enable_interface_endpoints" {
  description = "Create the billed interface endpoints (needed while the runtime is up)."
  type        = bool
  default     = false
}

variable "interface_endpoints" {
  description = "AWS services reached through interface endpoints."
  type        = list(string)
  default     = ["glue", "logs", "ecr.api", "ecr.dkr", "sts"]
}
