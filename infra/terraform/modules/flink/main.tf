# Amazon Managed Service for Apache Flink running the same PyFlink job as the local stack
# (flink_jobs/claims_job.py), packaged by infra/artifacts/package_flink.sh:
#   main.py                       entry point
#   lib/pyflink-dependencies.jar  Kafka connector + MSK IAM auth (unshaded kafka-clients)
#   site-packages/                our packages + fastavro/pyyaml/boto3 (manylinux, py3.11)
# Configuration arrives as runtime properties (flink_jobs/core/runtime_config.py).

data "aws_region" "current" {}
data "aws_caller_identity" "current" {}

locals {
  code_key = "flink/${var.name}.zip"

  job_properties = merge({
    "bootstrap-servers"        = var.bootstrap_servers
    "kafka-auth"               = "msk-iam"
    "registry-kind"            = "glue"
    "glue-registry"            = var.glue_registry_name
    "aws-region"               = data.aws_region.current.region
    "metrics-scope"            = "KinesisAnalytics" # only this group reaches CloudWatch
    "group-id"                 = var.group_id
    "raw-topic"                = var.topics.raw
    "validated-topic"          = var.topics.validated
    "alerts-topic"             = var.topics.alerts
    "late-topic"               = var.topics.late
    "dlq-topic"                = var.topics.dlq
    "delivery-guarantee"       = var.delivery_guarantee
    "out-of-orderness-minutes" = tostring(var.out_of_orderness_minutes)
  }, var.extra_job_properties)
}

resource "aws_s3_object" "code" {
  bucket      = var.artifacts_bucket
  key         = local.code_key
  source      = var.code_path
  source_hash = filemd5(var.code_path)
}

resource "aws_cloudwatch_log_group" "this" {
  name              = "/aws/kinesis-analytics/${var.name}"
  retention_in_days = var.log_retention_days
}

resource "aws_cloudwatch_log_stream" "this" {
  name           = "application"
  log_group_name = aws_cloudwatch_log_group.this.name
}

data "aws_iam_policy_document" "assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["kinesisanalytics.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}

resource "aws_iam_role" "this" {
  name               = "${var.name}-flink"
  assume_role_policy = data.aws_iam_policy_document.assume.json
}

locals {
  policy = {
    Version = "2012-10-17"
    Statement = concat(var.schema_reader_statements, [
      {
        Sid      = "ReadCode"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:GetObjectVersion"]
        Resource = ["${var.artifacts_bucket_arn}/${local.code_key}"]
      },
      {
        Sid      = "Logs"
        Effect   = "Allow"
        Action   = ["logs:PutLogEvents", "logs:DescribeLogStreams"]
        Resource = ["${aws_cloudwatch_log_group.this.arn}:*"]
      },
      {
        Sid      = "LogsDescribe"
        Effect   = "Allow"
        Action   = ["logs:DescribeLogGroups"]
        Resource = ["*"]
      },
      {
        # Managed Flink creates ENIs in our subnets to reach MSK (no resource-level ARNs)
        Sid    = "VpcAccess"
        Effect = "Allow"
        Action = [
          "ec2:DescribeVpcs",
          "ec2:DescribeSubnets",
          "ec2:DescribeSecurityGroups",
          "ec2:DescribeDhcpOptions",
          "ec2:DescribeNetworkInterfaces",
          "ec2:CreateNetworkInterface",
          "ec2:CreateNetworkInterfacePermission",
          "ec2:DeleteNetworkInterface",
        ]
        Resource = ["*"]
      },
      {
        Sid      = "KafkaCluster"
        Effect   = "Allow"
        Action   = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster"]
        Resource = [var.msk_cluster_arn]
      },
      {
        Sid      = "ReadRaw"
        Effect   = "Allow"
        Action   = ["kafka-cluster:DescribeTopic", "kafka-cluster:ReadData"]
        Resource = ["${var.topic_arn_prefix}/${var.topics.raw}"]
      },
      {
        Sid    = "WriteOutputs"
        Effect = "Allow"
        Action = ["kafka-cluster:DescribeTopic", "kafka-cluster:WriteData"]
        Resource = [
          for t in ["validated", "alerts", "late", "dlq"] : "${var.topic_arn_prefix}/${var.topics[t]}"
        ]
      },
      {
        Sid      = "ConsumerGroup"
        Effect   = "Allow"
        Action   = ["kafka-cluster:DescribeGroup", "kafka-cluster:AlterGroup"]
        Resource = ["${var.group_arn_prefix}/${var.group_id}"]
      },
      {
        # KafkaSink EXACTLY_ONCE: transactional ids are <group-id>-<sink>-<subtask>-<n>
        Sid      = "Transactions"
        Effect   = "Allow"
        Action   = ["kafka-cluster:DescribeTransactionalId", "kafka-cluster:AlterTransactionalId"]
        Resource = ["${var.transactional_id_arn_prefix}/${var.group_id}-*"]
      },
    ])
  }
}

resource "aws_iam_role_policy" "this" {
  name   = "flink-job"
  role   = aws_iam_role.this.id
  policy = jsonencode(local.policy)
}

resource "aws_kinesisanalyticsv2_application" "this" {
  name                   = var.name
  runtime_environment    = "FLINK-1_20"
  service_execution_role = aws_iam_role.this.arn
  # Billed per KPU-hour while running: off by default, switched on explicitly (README).
  start_application = var.running

  application_configuration {
    application_code_configuration {
      code_content_type = "ZIPFILE"
      code_content {
        s3_content_location {
          bucket_arn     = var.artifacts_bucket_arn
          file_key       = aws_s3_object.code.key
          object_version = aws_s3_object.code.version_id
        }
      }
    }

    application_snapshot_configuration {
      snapshots_enabled = true
    }

    environment_properties {
      property_group {
        property_group_id = "kinesis.analytics.flink.run.options"
        property_map = {
          python  = "main.py"
          jarfile = "lib/pyflink-dependencies.jar"
          pyFiles = "site-packages/"
        }
      }

      property_group {
        property_group_id = "ClaimsJob"
        property_map      = local.job_properties
      }

      dynamic "property_group" {
        for_each = length(var.kafka_properties) > 0 ? [1] : []
        content {
          property_group_id = "KafkaProperties"
          property_map      = var.kafka_properties
        }
      }
    }

    flink_application_configuration {
      # Exactly-once output is committed on checkpoint: interval = end-to-end latency floor.
      checkpoint_configuration {
        configuration_type            = "CUSTOM"
        checkpointing_enabled         = true
        checkpoint_interval           = var.checkpoint_interval_ms
        min_pause_between_checkpoints = 5000
      }

      monitoring_configuration {
        configuration_type = "CUSTOM"
        log_level          = "INFO"
        metrics_level      = "APPLICATION"
      }

      parallelism_configuration {
        configuration_type   = "CUSTOM"
        auto_scaling_enabled = false
        parallelism          = var.parallelism
        parallelism_per_kpu  = 1
      }
    }

    run_configuration {
      application_restore_configuration {
        application_restore_type = "RESTORE_FROM_LATEST_SNAPSHOT"
      }
      flink_run_configuration {
        allow_non_restored_state = false
      }
    }

    vpc_configuration {
      subnet_ids         = var.subnet_ids
      security_group_ids = var.security_group_ids
    }
  }

  cloudwatch_logging_options {
    log_stream_arn = aws_cloudwatch_log_stream.this.arn
  }

  depends_on = [aws_iam_role_policy.this]
}
