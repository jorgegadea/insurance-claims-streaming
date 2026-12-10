# Insurance claims streaming pipeline on AWS (ADR 0006).
#
#   foundation (always, ~free)   S3 lake + artifacts, Glue Schema Registry, Glue catalog +
#                                Athena, budget, VPC (no NAT)
#   runtime (runtime_enabled)    MSK Serverless, interface endpoints, Managed Flink,
#                                EMR Serverless, tools task (ECS), CloudWatch alarms
#
# Same code as the local stack; only the switches differ (clients/, runtime_config.py).

locals {
  name    = "claims-${var.environment}"
  runtime = var.runtime_enabled ? 1 : 0

  topics = {
    raw       = "insurance.events.raw"
    validated = "insurance.events.validated"
    alerts    = "insurance.alerts"
    late      = "insurance.events.late"
    dlq       = "insurance.events.dlq"
  }
  group_id = "claims-rules"

  # lake tables registered in the Glue catalog (bronze stays raw JSON for replays)
  catalog_tables = [
    "silver/events", "silver/claims", "silver/alerts",
    "gold/dim_date", "gold/dim_policy", "gold/fact_claim",
    "gold/agg_alerts_daily", "gold/agg_claims_monthly", "gold/agg_dlq_daily",
    "quality/results",
  ]
}

# =================================================================== foundation
module "network" {
  source                     = "../../modules/network"
  name                       = local.name
  azs                        = var.azs
  enable_interface_endpoints = var.runtime_enabled
}

module "storage" {
  source        = "../../modules/storage"
  name          = local.name
  force_destroy = var.force_destroy
}

module "schema_registry" {
  source        = "../../modules/schema_registry"
  registry_name = "insurance-claims"
  schemas = {
    "${local.topics.raw}-value" = "${path.module}/../../../../schemas/insurance_event.v1.avsc"
  }
}

module "catalog" {
  source          = "../../modules/catalog"
  name            = local.name
  database_name   = replace(local.name, "-", "_")
  lake_bucket_arn = module.storage.lake_bucket_arn
  lake_root       = module.storage.lake_root
  tables          = local.catalog_tables
  results_bucket  = module.storage.artifacts_bucket
}

module "budget" {
  source            = "../../modules/budget"
  name              = local.name
  monthly_limit_usd = var.budget_monthly_usd
  emails            = var.budget_emails
}

# ====================================================================== runtime
module "msk" {
  count             = local.runtime
  source            = "../../modules/msk"
  name              = local.name
  vpc_id            = module.network.vpc_id
  vpc_cidr          = module.network.vpc_cidr
  subnet_ids        = module.network.subnet_ids
  s3_prefix_list_id = module.network.s3_prefix_list_id
}

module "flink" {
  count                       = local.runtime
  source                      = "../../modules/flink"
  name                        = local.name
  code_path                   = "${var.artifacts_dir}/flink-app.zip"
  artifacts_bucket            = module.storage.artifacts_bucket
  artifacts_bucket_arn        = module.storage.artifacts_bucket_arn
  running                     = var.flink_running
  parallelism                 = var.flink_parallelism
  delivery_guarantee          = var.delivery_guarantee
  subnet_ids                  = module.network.subnet_ids
  security_group_ids          = [module.msk[0].client_security_group_id]
  bootstrap_servers           = module.msk[0].bootstrap_brokers
  msk_cluster_arn             = module.msk[0].cluster_arn
  topic_arn_prefix            = module.msk[0].topic_arn_prefix
  group_arn_prefix            = module.msk[0].group_arn_prefix
  transactional_id_arn_prefix = module.msk[0].transactional_id_arn_prefix
  topics                      = local.topics
  group_id                    = local.group_id
  glue_registry_name          = module.schema_registry.registry_name
  schema_reader_statements    = module.schema_registry.reader_statements
}

module "spark" {
  count                = local.runtime
  source               = "../../modules/spark"
  name                 = local.name
  artifacts_dir        = "${var.artifacts_dir}/spark"
  artifacts_bucket     = module.storage.artifacts_bucket
  artifacts_bucket_arn = module.storage.artifacts_bucket_arn
  lake_bucket_arn      = module.storage.lake_bucket_arn
  lake_root            = module.storage.lake_root
  subnet_ids           = module.network.subnet_ids
  security_group_ids   = [module.msk[0].client_security_group_id]
  bootstrap_servers    = module.msk[0].bootstrap_brokers
  msk_cluster_arn      = module.msk[0].cluster_arn
  topic_arn_prefix     = module.msk[0].topic_arn_prefix
  group_arn_prefix     = module.msk[0].group_arn_prefix
  read_topics          = [local.topics.validated, local.topics.alerts, local.topics.late, local.topics.dlq]
  schedule_enabled     = var.lake_schedule_enabled
}

module "tools" {
  count                    = local.runtime
  source                   = "../../modules/tools"
  name                     = "${local.name}-tools"
  image_tag                = var.image_tag
  force_delete             = var.force_destroy
  bootstrap_servers        = module.msk[0].bootstrap_brokers
  msk_cluster_arn          = module.msk[0].cluster_arn
  topic_arn_prefix         = module.msk[0].topic_arn_prefix
  group_arn_prefix         = module.msk[0].group_arn_prefix
  topics                   = values(local.topics)
  glue_registry_name       = module.schema_registry.registry_name
  schema_reader_statements = module.schema_registry.reader_statements
}

module "observability" {
  count                  = local.runtime
  source                 = "../../modules/observability"
  name                   = local.name
  alert_emails           = var.alert_emails
  flink_application_name = module.flink[0].application_name
  msk_cluster_name       = local.name
  consumer_group         = local.group_id
  raw_topic              = local.topics.raw
  emr_application_id     = module.spark[0].application_id
}

check "runtime_switches" {
  assert {
    condition     = var.runtime_enabled || !(var.flink_running || var.lake_schedule_enabled)
    error_message = "flink_running / lake_schedule_enabled have no effect without runtime_enabled."
  }
}
