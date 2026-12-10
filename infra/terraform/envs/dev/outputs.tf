output "region" {
  description = "Region of the deployment."
  value       = var.region
}

output "lake_root" {
  description = "Lake root (s3)."
  value       = module.storage.lake_root
}

output "artifacts_bucket" {
  description = "Artifacts bucket."
  value       = module.storage.artifacts_bucket
}

output "glue_registry" {
  description = "Glue Schema Registry name."
  value       = module.schema_registry.registry_name
}

output "athena_workgroup" {
  description = "Athena workgroup for the lake."
  value       = module.catalog.athena_workgroup
}

output "crawler_name" {
  description = "Glue crawler registering the Delta tables."
  value       = module.catalog.crawler_name
}

output "bootstrap_servers" {
  description = "MSK IAM bootstrap (runtime only)."
  value       = one(module.msk[*].bootstrap_brokers)
}

output "flink_application" {
  description = "Managed Flink application name (runtime only)."
  value       = one(module.flink[*].application_name)
}

output "emr_application_id" {
  description = "EMR Serverless application id (runtime only)."
  value       = one(module.spark[*].application_id)
}

output "emr_job_role_arn" {
  description = "EMR job runtime role (runtime only)."
  value       = one(module.spark[*].job_role_arn)
}

output "emr_job_driver" {
  description = "JobDriver JSON for manual runs (runtime only)."
  value       = one(module.spark[*].job_driver_json)
}

output "ecr_repository" {
  description = "Tools image repository (runtime only)."
  value       = one(module.tools[*].repository_url)
}

output "ecs_cluster" {
  description = "Cluster for one-off tool tasks (runtime only)."
  value       = one(module.tools[*].cluster_name)
}

output "tools_task_definition" {
  description = "Tools task definition (runtime only)."
  value       = one(module.tools[*].task_definition_arn)
}

output "task_network" {
  description = "awsvpcConfiguration for `aws ecs run-task` (runtime only)."
  value = var.runtime_enabled ? {
    subnets        = module.network.subnet_ids
    securityGroups = [module.msk[0].client_security_group_id]
    assignPublicIp = "DISABLED"
  } : null
}

output "alarms" {
  description = "CloudWatch alarm names (runtime only)."
  value       = one(module.observability[*].alarm_names)
}
