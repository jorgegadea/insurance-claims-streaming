# MSK Serverless: IAM auth only (port 9098), no brokers to size, billed per cluster-hour,
# partition-hour and GB. Topics are created by tools/create_topics.py (Kafka Admin API over
# IAM): the AWS provider has no MSK topic resource, and the topic contract lives next to the
# docker-compose one in code.

resource "aws_security_group" "clients" {
  name        = "${var.name}-kafka-clients"
  description = "Attached to every Kafka client: Flink, Spark, tools task"
  vpc_id      = var.vpc_id
  tags        = { Name = "${var.name}-kafka-clients" }
}

resource "aws_vpc_security_group_egress_rule" "clients_all" {
  security_group_id = aws_security_group.clients.id
  description       = "Inside the VPC only (no route out of it anyway)"
  cidr_ipv4         = var.vpc_cidr
  ip_protocol       = "-1"
}

resource "aws_vpc_security_group_egress_rule" "clients_s3" {
  security_group_id = aws_security_group.clients.id
  description       = "S3 through the gateway endpoint (AWS-managed prefix list)"
  prefix_list_id    = var.s3_prefix_list_id
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}

resource "aws_security_group" "cluster" {
  name        = "${var.name}-msk"
  description = "MSK Serverless: IAM listener from Kafka clients only"
  vpc_id      = var.vpc_id
  tags        = { Name = "${var.name}-msk" }
}

resource "aws_vpc_security_group_ingress_rule" "cluster_iam" {
  security_group_id            = aws_security_group.cluster.id
  description                  = "Kafka IAM (SASL/SSL)"
  referenced_security_group_id = aws_security_group.clients.id
  ip_protocol                  = "tcp"
  from_port                    = 9098
  to_port                      = 9098
}

resource "aws_msk_serverless_cluster" "this" {
  cluster_name = var.name

  vpc_config {
    subnet_ids         = var.subnet_ids
    security_group_ids = [aws_security_group.cluster.id]
  }

  client_authentication {
    sasl {
      iam {
        enabled = true
      }
    }
  }
}

locals {
  # arn:aws:kafka:<region>:<account>:cluster/<name>/<uuid>
  cluster_uuid = element(split("/", aws_msk_serverless_cluster.this.arn), 2)
  arn_base     = element(split(":cluster/", aws_msk_serverless_cluster.this.arn), 0)
  scope        = "${var.name}/${local.cluster_uuid}"
}
