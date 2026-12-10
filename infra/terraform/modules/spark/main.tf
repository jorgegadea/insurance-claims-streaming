# EMR Serverless runs the lake jobs (spark_jobs) on emr-spark-8.1.0 = Spark 4.1.1 +
# Delta 4.2.0, the exact versions the local image and CI test (ADR 0004).
# Same code as locally: `all` (Kafka -> bronze -> silver -> gold, availableNow) then `dq`.
# Pre-initialized capacity is off and auto-stop is short: idle costs nothing.

data "aws_caller_identity" "current" {}

locals {
  prefix  = "spark/${var.name}"
  objects = { entry = "main.py", py_files = "spark_jobs.zip", jar = "spark-kafka-msk.jar" }
  uris    = { for k, f in local.objects : k => "s3://${var.artifacts_bucket}/${local.prefix}/${f}" }

  env = {
    SPARK_JARS_PREINSTALLED = "1" # no Maven at runtime: jars come from S3 and the release
    KAFKA_AUTH              = "msk-iam"
    KAFKA_BOOTSTRAP         = var.bootstrap_servers
    LAKE_ROOT               = var.lake_root
  }

  spark_submit_parameters = join(" ", concat(
    [
      "--conf spark.jars=${join(",", concat([local.uris.jar], var.delta_jars))}",
      "--conf spark.submit.pyFiles=${local.uris.py_files}",
      "--conf spark.sql.shuffle.partitions=${var.shuffle_partitions}",
    ],
    # small workers: the demo volume fits in one executor; EMR bills vCPU/GB per second
    [for k, v in var.spark_conf : "--conf ${k}=${v}"],
    # read by the driver only (session setup, argument defaults); executors get the plan
    [for k, v in local.env : "--conf spark.emr-serverless.driverEnv.${k}=${v}"],
  ))

  job_driver = {
    SparkSubmit = {
      EntryPoint            = local.uris.entry
      EntryPointArguments   = var.commands
      SparkSubmitParameters = local.spark_submit_parameters
    }
  }
}

resource "aws_s3_object" "artifact" {
  for_each    = local.objects
  bucket      = var.artifacts_bucket
  key         = "${local.prefix}/${each.value}"
  source      = "${var.artifacts_dir}/${each.value}"
  source_hash = filemd5("${var.artifacts_dir}/${each.value}")
}

resource "aws_emrserverless_application" "this" {
  name          = var.name
  release_label = var.release_label
  type          = "spark"
  architecture  = "X86_64"

  auto_start_configuration {
    enabled = true
  }

  auto_stop_configuration {
    enabled              = true
    idle_timeout_minutes = 5
  }

  maximum_capacity {
    cpu    = var.max_vcpu
    memory = var.max_memory
  }

  network_configuration {
    subnet_ids         = var.subnet_ids
    security_group_ids = var.security_group_ids
  }
}

# ------------------------------------------------------------------------- job runtime role
data "aws_iam_policy_document" "job_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["emr-serverless.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}

resource "aws_iam_role" "job" {
  name               = "${var.name}-spark-job"
  assume_role_policy = data.aws_iam_policy_document.job_assume.json
}

locals {
  job_policy = {
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ReadArtifacts"
        Effect   = "Allow"
        Action   = ["s3:GetObject"]
        Resource = ["${var.artifacts_bucket_arn}/${local.prefix}/*"]
      },
      {
        Sid      = "LakeList"
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:GetBucketLocation"]
        Resource = [var.lake_bucket_arn]
      },
      {
        Sid      = "LakeObjects"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
        Resource = ["${var.lake_bucket_arn}/*"]
      },
      {
        Sid      = "KafkaCluster"
        Effect   = "Allow"
        Action   = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster"]
        Resource = [var.msk_cluster_arn]
      },
      {
        Sid      = "ReadOutputs"
        Effect   = "Allow"
        Action   = ["kafka-cluster:DescribeTopic", "kafka-cluster:ReadData"]
        Resource = [for t in var.read_topics : "${var.topic_arn_prefix}/${t}"]
      },
      {
        # Structured Streaming keeps offsets in its checkpoint; its group ids are generated
        Sid      = "ConsumerGroups"
        Effect   = "Allow"
        Action   = ["kafka-cluster:DescribeGroup", "kafka-cluster:AlterGroup"]
        Resource = ["${var.group_arn_prefix}/spark-kafka-*"]
      },
    ]
  }
}

resource "aws_iam_role_policy" "job" {
  name   = "spark-job"
  role   = aws_iam_role.job.id
  policy = jsonencode(local.job_policy)
}

# -------------------------------------------------------------------------------- schedule
data "aws_iam_policy_document" "scheduler_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["scheduler.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}

resource "aws_iam_role" "scheduler" {
  name               = "${var.name}-spark-scheduler"
  assume_role_policy = data.aws_iam_policy_document.scheduler_assume.json
}

data "aws_iam_policy_document" "scheduler" {
  statement {
    sid       = "StartJob"
    actions   = ["emr-serverless:StartJobRun"]
    resources = [aws_emrserverless_application.this.arn]
  }

  statement {
    sid       = "PassJobRole"
    actions   = ["iam:PassRole"]
    resources = [aws_iam_role.job.arn]
  }
}

resource "aws_iam_role_policy" "scheduler" {
  name   = "start-spark-job"
  role   = aws_iam_role.scheduler.id
  policy = data.aws_iam_policy_document.scheduler.json
}

resource "aws_scheduler_schedule" "lake" {
  name                = "${var.name}-lake-refresh"
  description         = "Kafka -> bronze -> silver -> gold (availableNow), then data quality"
  state               = var.schedule_enabled ? "ENABLED" : "DISABLED"
  schedule_expression = var.schedule_expression

  flexible_time_window {
    mode = "OFF"
  }

  target {
    # Universal target: calls emr-serverless:StartJobRun with this JSON as the request
    arn      = "arn:aws:scheduler:::aws-sdk:emrserverless:startJobRun"
    role_arn = aws_iam_role.scheduler.arn
    input = jsonencode({
      ApplicationId    = aws_emrserverless_application.this.id
      ExecutionRoleArn = aws_iam_role.job.arn
      ClientToken      = "<aws.scheduler.execution-id>" # idempotent per scheduled run
      Name             = "lake-refresh"
      JobDriver        = local.job_driver
    })

    retry_policy {
      maximum_retry_attempts = 0 # a failed refresh is retried by the next one
    }
  }
}
