output "database_name" {
  description = "Glue database."
  value       = aws_glue_catalog_database.this.name
}

output "crawler_name" {
  description = "Run after a lake refresh: aws glue start-crawler --name <this>."
  value       = aws_glue_crawler.delta.name
}

output "athena_workgroup" {
  description = "Athena workgroup."
  value       = aws_athena_workgroup.this.name
}
