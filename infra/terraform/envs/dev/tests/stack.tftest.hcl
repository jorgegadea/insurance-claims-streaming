# `terraform test` with a mocked AWS provider: plans (and mock-applies) the whole stack without
# credentials or an account and asserts the decisions that matter (ADR 0006). Runs in CI.

mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }

  mock_data "aws_region" {
    defaults = { region = "eu-west-1" }
  }

  mock_data "aws_iam_policy_document" {
    defaults = { json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}" }
  }

  mock_resource "aws_msk_serverless_cluster" {
    defaults = {
      arn                        = "arn:aws:kafka:eu-west-1:123456789012:cluster/claims-dev/0b1c2d3e-aaaa-bbbb-cccc-1234567890ab-s1"
      bootstrap_brokers_sasl_iam = "boot-abc.c1.kafka-serverless.eu-west-1.amazonaws.com:9098"
    }
  }

  mock_resource "aws_s3_bucket" {
    defaults = { arn = "arn:aws:s3:::claims-dev-bucket-123456789012" }
  }

  mock_resource "aws_iam_role" {
    defaults = { arn = "arn:aws:iam::123456789012:role/mock" }
  }

  mock_resource "aws_cloudwatch_log_group" {
    defaults = { arn = "arn:aws:logs:eu-west-1:123456789012:log-group:mock" }
  }

  mock_resource "aws_cloudwatch_log_stream" {
    defaults = { arn = "arn:aws:logs:eu-west-1:123456789012:log-group:mock:log-stream:application" }
  }

  mock_resource "aws_glue_registry" {
    defaults = { arn = "arn:aws:glue:eu-west-1:123456789012:registry/insurance-claims" }
  }

  mock_resource "aws_glue_schema" {
    defaults = { arn = "arn:aws:glue:eu-west-1:123456789012:schema/insurance-claims/insurance.events.raw-value" }
  }

  mock_resource "aws_sns_topic" {
    defaults = { arn = "arn:aws:sns:eu-west-1:123456789012:claims-dev-alerts" }
  }

  mock_resource "aws_kinesisanalyticsv2_application" {
    defaults = { arn = "arn:aws:kinesisanalytics:eu-west-1:123456789012:application/claims-dev" }
  }

  mock_resource "aws_emrserverless_application" {
    defaults = { arn = "arn:aws:emr-serverless:eu-west-1:123456789012:/applications/00abc" }
  }
}

variables {
  budget_emails = ["ops@example.com"]
  artifacts_dir = "tests/fixtures"
}

run "foundation_only_by_default" {
  command = plan

  assert {
    condition     = length(module.msk) == 0 && length(module.flink) == 0 && length(module.spark) == 0
    error_message = "Billed runtime must be off unless runtime_enabled = true."
  }

  assert {
    condition     = length(module.network.interface_endpoints) == 0
    error_message = "Interface endpoints are billed per hour: none while the runtime is off."
  }

  assert {
    condition     = module.schema_registry.registry_name == "insurance-claims"
    error_message = "Registry name is part of the job contract (--glue-registry)."
  }

  assert {
    condition     = module.storage.lake_root == "s3://claims-dev-lake-123456789012/lake"
    error_message = "Lake root naming changed."
  }
}

run "schema_contract" {
  command = plan

  assert {
    condition     = module.schema_registry.schema_definitions["insurance.events.raw-value"] == file("../../../../schemas/insurance_event.v1.avsc")
    error_message = "The registered schema must be the repo's .avsc, under the <topic>-value name."
  }

  assert {
    condition     = module.schema_registry.schema_compatibility["insurance.events.raw-value"] == "BACKWARD"
    error_message = "BACKWARD: consumers on v1 must read records of any later version."
  }
}

run "runtime_on" {
  command = apply # mocked: no AWS calls; computed values become known

  variables {
    runtime_enabled = true
  }

  assert {
    condition     = length(module.network.interface_endpoints) == 5
    error_message = "glue, logs, ecr.api, ecr.dkr and sts endpoints are needed without a NAT gateway."
  }

  assert {
    condition = alltrue([
      module.flink[0].job_properties["kafka-auth"] == "msk-iam",
      module.flink[0].job_properties["registry-kind"] == "glue",
      module.flink[0].job_properties["metrics-scope"] == "KinesisAnalytics",
      module.flink[0].job_properties["delivery-guarantee"] == "exactly-once",
      module.flink[0].job_properties["bootstrap-servers"] == "boot-abc.c1.kafka-serverless.eu-west-1.amazonaws.com:9098",
    ])
    error_message = "Flink runtime properties do not match the AWS wiring of claims_job.py."
  }

  assert {
    condition     = length(module.observability[0].alarm_names) == 7
    error_message = "Every Prometheus paging alert needs its CloudWatch alarm."
  }

  assert {
    condition     = output.task_network.assignPublicIp == "DISABLED"
    error_message = "Tool tasks run in private subnets."
  }
}

run "flink_stays_stopped_unless_asked" {
  command = apply # mocked: no AWS calls; computed values become known

  variables {
    runtime_enabled = true
  }

  assert {
    condition     = module.flink[0].application_name == "claims-dev"
    error_message = "Application name is the CloudWatch dimension used by the alarms."
  }

  assert {
    condition     = !var.flink_running && !var.lake_schedule_enabled
    error_message = "Defaults must not start billed compute."
  }
}

run "single_az_is_rejected" {
  command = plan

  variables {
    azs = ["eu-west-1a"]
  }

  expect_failures = [var.azs]
}
