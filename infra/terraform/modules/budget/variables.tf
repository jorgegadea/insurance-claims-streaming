variable "name" {
  description = "Name prefix."
  type        = string
}

variable "monthly_limit_usd" {
  description = "Monthly budget in USD."
  type        = number
}

variable "emails" {
  description = "Who gets the budget alerts."
  type        = list(string)

  validation {
    condition     = length(var.emails) > 0
    error_message = "A budget without subscribers alerts nobody: give at least one email."
  }
}

variable "actual_thresholds_pct" {
  description = "Alert when actual spend crosses these percentages of the limit."
  type        = list(number)
  default     = [50, 80, 100]
}
