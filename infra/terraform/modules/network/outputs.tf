output "vpc_id" {
  description = "VPC id."
  value       = aws_vpc.this.id
}

output "vpc_cidr" {
  description = "VPC CIDR."
  value       = aws_vpc.this.cidr_block
}

output "subnet_ids" {
  description = "Private subnet ids, one per AZ."
  value       = aws_subnet.private[*].id
}

output "interface_endpoints" {
  description = "Interface endpoint ids by service."
  value       = { for k, v in aws_vpc_endpoint.interface : k => v.id }
}

output "s3_prefix_list_id" {
  description = "AWS-managed prefix list of the S3 gateway endpoint."
  value       = aws_vpc_endpoint.s3.prefix_list_id
}
