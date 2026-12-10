output "lake_bucket" {
  description = "Lake bucket name."
  value       = aws_s3_bucket.this["lake"].bucket
}

output "lake_bucket_arn" {
  description = "Lake bucket ARN."
  value       = aws_s3_bucket.this["lake"].arn
}

output "artifacts_bucket" {
  description = "Artifacts bucket name."
  value       = aws_s3_bucket.this["artifacts"].bucket
}

output "artifacts_bucket_arn" {
  description = "Artifacts bucket ARN."
  value       = aws_s3_bucket.this["artifacts"].arn
}

output "lake_root" {
  description = "Lake root URI used by the Spark jobs (--lake)."
  value       = "s3://${aws_s3_bucket.this["lake"].bucket}/lake"
}
