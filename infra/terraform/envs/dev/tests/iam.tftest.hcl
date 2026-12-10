# Least privilege, asserted on the rendered role policies (jsonencode, known at plan time).
# Real provider with fake credentials: overrides supply what needs an account (identity) or
# is computed by AWS (ARNs), so `plan` makes no API call.

provider "aws" {
  region                      = "eu-west-1"
  access_key                  = "mock"
  secret_key                  = "mock"
  skip_credentials_validation = true
  skip_requesting_account_id  = true
  skip_metadata_api_check     = true
}

variables {
  budget_emails   = ["ops@example.com"]
  artifacts_dir   = "tests/fixtures"
  runtime_enabled = true
}

override_data {
  target = module.storage.data.aws_caller_identity.current
  values = { account_id = "123456789012" }
}

override_data {
  target = module.flink[0].data.aws_caller_identity.current
  values = { account_id = "123456789012" }
}

override_data {
  target = module.spark[0].data.aws_caller_identity.current
  values = { account_id = "123456789012" }
}

override_data {
  target = module.catalog.data.aws_caller_identity.current
  values = { account_id = "123456789012" }
}

override_data {
  target = module.tools[0].data.aws_caller_identity.current
  values = { account_id = "123456789012" }
}

override_resource {
  target          = module.msk[0].aws_msk_serverless_cluster.this
  override_during = plan
  values = {
    arn                        = "arn:aws:kafka:eu-west-1:123456789012:cluster/claims-dev/uuid-1"
    bootstrap_brokers_sasl_iam = "boot-abc.c1.kafka-serverless.eu-west-1.amazonaws.com:9098"
  }
}

override_resource {
  target          = module.storage.aws_s3_bucket.this
  override_during = plan
  values          = { arn = "arn:aws:s3:::claims-dev-bucket" }
}

override_resource {
  target          = module.schema_registry.aws_glue_registry.this
  override_during = plan
  values          = { arn = "arn:aws:glue:eu-west-1:123456789012:registry/insurance-claims" }
}

override_resource {
  target          = module.schema_registry.aws_glue_schema.this
  override_during = plan
  values          = { arn = "arn:aws:glue:eu-west-1:123456789012:schema/insurance-claims/insurance.events.raw-value" }
}

override_resource {
  target          = module.flink[0].aws_cloudwatch_log_group.this
  override_during = plan
  values          = { arn = "arn:aws:logs:eu-west-1:123456789012:log-group:/aws/kinesis-analytics/claims-dev" }
}

override_resource {
  target          = module.spark[0].aws_iam_role.job
  override_during = plan
  values          = { arn = "arn:aws:iam::123456789012:role/claims-dev-spark-job" }
}

override_resource {
  target          = module.spark[0].aws_emrserverless_application.this
  override_during = plan
  values          = { arn = "arn:aws:emr-serverless:eu-west-1:123456789012:/applications/00abc", id = "00abc" }
}

run "flink_role" {
  command = plan

  assert {
    condition = alltrue([
      for s in jsondecode(module.flink[0].policy_json).Statement :
      !anytrue([for a in flatten([s.Action]) : endswith(a, ":*")])
    ])
    error_message = "No wildcard actions."
  }

  assert {
    condition = alltrue([
      for s in jsondecode(module.flink[0].policy_json).Statement :
      contains(["VpcAccess", "LogsDescribe"], s.Sid) || !contains(flatten([s.Resource]), "*")
    ])
    error_message = "Resource '*' only where the action takes no ARN (ENIs, DescribeLogGroups)."
  }

  assert {
    condition = one([
      for s in jsondecode(module.flink[0].policy_json).Statement : s.Resource if s.Sid == "ReadRaw"
    ]) == ["arn:aws:kafka:eu-west-1:123456789012:topic/claims-dev/uuid-1/insurance.events.raw"]
    error_message = "The job reads exactly one topic."
  }

  assert {
    condition = !contains(flatten([
      for s in jsondecode(module.flink[0].policy_json).Statement : flatten([s.Resource]) if s.Sid == "WriteOutputs"
    ]), "arn:aws:kafka:eu-west-1:123456789012:topic/claims-dev/uuid-1/insurance.events.raw")
    error_message = "The job must not write to its own input."
  }

  assert {
    condition = one([
      for s in jsondecode(module.flink[0].policy_json).Statement : s.Resource if s.Sid == "Transactions"
    ]) == ["arn:aws:kafka:eu-west-1:123456789012:transactional-id/claims-dev/uuid-1/claims-rules-*"]
    error_message = "Transactional ids scoped to the job's prefix (KafkaSink EXACTLY_ONCE)."
  }
}

run "spark_role" {
  command = plan

  assert {
    condition = alltrue([
      for r in flatten([
        for s in jsondecode(module.spark[0].policy_json).Statement : flatten([s.Resource]) if s.Sid == "ReadOutputs"
      ]) : !endswith(r, "/insurance.events.raw")
    ])
    error_message = "The lake reads the job's outputs, never the raw topic."
  }

  assert {
    condition = !anytrue([
      for s in jsondecode(module.spark[0].policy_json).Statement :
      anytrue([for a in flatten([s.Action]) : startswith(a, "kafka-cluster:Write")])
    ])
    error_message = "The lake jobs never write to Kafka."
  }
}

run "tools_role" {
  command = plan

  assert {
    condition = contains(flatten([
      for s in jsondecode(module.tools[0].policy_json).Statement : flatten([s.Action]) if s.Sid == "KafkaCluster"
    ]), "kafka-cluster:WriteDataIdempotently")
    error_message = "The generator uses an idempotent producer: needs WriteDataIdempotently."
  }

  assert {
    condition = contains(flatten([
      for s in jsondecode(module.tools[0].policy_json).Statement : flatten([s.Action])
    ]), "glue:GetSchemaByDefinition")
    error_message = "Producers look the schema version up by definition."
  }
}
