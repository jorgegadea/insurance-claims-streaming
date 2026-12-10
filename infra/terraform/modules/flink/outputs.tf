output "application_name" {
  description = "Managed Flink application name (CloudWatch dimension `Application`)."
  value       = aws_kinesisanalyticsv2_application.this.name
}

output "application_arn" {
  description = "Application ARN."
  value       = aws_kinesisanalyticsv2_application.this.arn
}

output "role_arn" {
  description = "Service execution role."
  value       = aws_iam_role.this.arn
}

output "job_properties" {
  description = "Effective ClaimsJob runtime properties (for review in plans/tests)."
  value       = local.job_properties
}

output "log_group" {
  description = "Application log group."
  value       = aws_cloudwatch_log_group.this.name
}

output "policy_json" {
  description = "Execution role policy (asserted in terraform test)."
  value       = jsonencode(local.policy)
}
