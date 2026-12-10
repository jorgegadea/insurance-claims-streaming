output "repository_url" {
  description = "ECR repository URL (docker push target)."
  value       = aws_ecr_repository.this.repository_url
}

output "cluster_name" {
  description = "ECS cluster for one-off tasks."
  value       = aws_ecs_cluster.this.name
}

output "task_definition_arn" {
  description = "Tools task definition."
  value       = aws_ecs_task_definition.this.arn
}

output "policy_json" {
  description = "Task role policy (asserted in terraform test)."
  value       = jsonencode(local.task_policy)
}
