variable "name" {
  description = "Name prefix; bucket names also carry the account id to be globally unique."
  type        = string
}

variable "force_destroy" {
  description = "Let `terraform destroy` empty the buckets (dev). Keep false for real data."
  type        = bool
  default     = false
}
