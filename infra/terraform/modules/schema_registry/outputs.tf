output "registry_name" {
  description = "Registry name."
  value       = aws_glue_registry.this.registry_name
}

output "registry_arn" {
  description = "Registry ARN."
  value       = aws_glue_registry.this.arn
}

output "schema_arns" {
  description = "Schema ARNs by name."
  value       = { for k, v in aws_glue_schema.this : k => v.arn }
}

output "reader_statements" {
  description = "IAM statements to read schemas of this registry (merged into client roles)."
  value       = local.reader_statements
}

output "schema_compatibility" {
  description = "Compatibility mode by schema name."
  value       = { for k, v in aws_glue_schema.this : k => v.compatibility }
}

output "schema_definitions" {
  description = "Registered definitions by schema name."
  value       = { for k, v in aws_glue_schema.this : k => v.schema_definition }
}
