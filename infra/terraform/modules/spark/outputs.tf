output "application_id" {
  description = "EMR Serverless application id."
  value       = aws_emrserverless_application.this.id
}

output "job_role_arn" {
  description = "Job runtime role."
  value       = aws_iam_role.job.arn
}

output "job_driver_json" {
  description = "JobDriver for `aws emr-serverless start-job-run --job-driver` (manual runs)."
  value       = jsonencode(local.job_driver)
}

output "schedule_name" {
  description = "Scheduler schedule name."
  value       = aws_scheduler_schedule.lake.name
}

output "policy_json" {
  description = "Job role policy (asserted in terraform test)."
  value       = jsonencode(local.job_policy)
}
