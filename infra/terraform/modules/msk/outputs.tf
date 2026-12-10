output "cluster_arn" {
  description = "Cluster ARN."
  value       = aws_msk_serverless_cluster.this.arn
}

output "bootstrap_brokers" {
  description = "SASL/IAM bootstrap string (port 9098)."
  value       = aws_msk_serverless_cluster.this.bootstrap_brokers_sasl_iam
}

output "client_security_group_id" {
  description = "Security group every Kafka client attaches."
  value       = aws_security_group.clients.id
}

output "topic_arn_prefix" {
  description = "Prefix of topic ARNs for IAM: <prefix>/<topic>."
  value       = "${local.arn_base}:topic/${local.scope}"
}

output "group_arn_prefix" {
  description = "Prefix of consumer group ARNs for IAM: <prefix>/<group>."
  value       = "${local.arn_base}:group/${local.scope}"
}

output "transactional_id_arn_prefix" {
  description = "Prefix of transactional id ARNs for IAM: <prefix>/<id>."
  value       = "${local.arn_base}:transactional-id/${local.scope}"
}
