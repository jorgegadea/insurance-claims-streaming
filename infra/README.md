# Deploy on AWS

Terraform for the same pipeline on managed services ([ADR 0006](../docs/adr/0006-aws-deployment-serverless-terraform.md)):
MSK Serverless → Managed Service for Apache Flink → S3/Delta via EMR Serverless, Glue Schema
Registry, Glue Data Catalog + Athena, CloudWatch alarms → SNS, an AWS Budget.

```
infra/
├── artifacts/   package.sh → dist/aws (Flink zip, Spark zip + jar) + check_artifacts.py
├── scripts/     push_image.sh · run_task.sh · run_lake.sh
└── terraform/
    ├── modules/ network · storage · msk · schema_registry · flink · spark · catalog
    │            tools · observability · budget
    └── envs/dev main.tf (foundation + runtime switch) · tests/*.tftest.hcl
```

## Two layers, three switches

| Layer | Resources | Idle cost |
|---|---|---|
| foundation (always) | VPC (no NAT), S3 lake + artifacts, Glue registry + schema, Glue DB + crawler, Athena workgroup, budget | cents/month (S3 storage) |
| runtime (`runtime_enabled`) | MSK Serverless, 5 interface endpoints, Managed Flink app, EMR Serverless app + schedule, ECR + ECS tools task, alarms | ~$0.80/h even with nothing running |

`flink_running` starts the Flink app (KPU-hours). `lake_schedule_enabled` runs the lake
refresh hourly. All three default to `false`.

## Cost per hour

Prices are **us-east-1, December 2026**, from the AWS pricing pages listed at the end. In
eu-west-1 they are usually 5–15% higher, so check the
[AWS Pricing Calculator](https://calculator.aws/) for your region before you apply.

| Item | Rate | Demo hour |
|---|---|---|
| MSK Serverless cluster | $0.75 / cluster-hour | $0.75 |
| MSK partitions (9) | $0.0015 / partition-hour | $0.014 |
| MSK data in/out (a few MB) | $0.10 / GB in, $0.05 / GB out | < $0.01 |
| Managed Flink, parallelism 1 | $0.11 / KPU-hour × (1 + 1 orchestration KPU) | $0.22 |
| Managed Flink running storage | 50 GB/KPU × $0.10 / GB-month | $0.007 |
| Interface endpoints (5, one AZ) | $0.01 / endpoint-hour + $0.01 / GB | $0.05 |
| EMR Serverless lake run (~6 vCPU, 15 GB, ~6 min) | $0.052624 / vCPU-hour, $0.0057785 / GB-hour | ~$0.04 per run |
| Fargate tools task (1 vCPU, 2 GB, ~5 min) | $0.04048 / vCPU-hour, $0.004445 / GB-hour | < $0.01 |
| CloudWatch (alarms, custom metrics, logs) | per alarm-metric / metric-month / GB | ~$0.02 (approx.) |
| **Total, everything on** | | **≈ $1.10 / hour** |

- **Left on by mistake for a month:** about $800. MSK Serverless's cluster-hour alone is
  ~$550. The budget alerts you and the switches stop it. Nothing stops it automatically.
- **Runtime on, Flink stopped:** about $0.82/h, mostly MSK plus the endpoints.
- **Foundation only:** cents a month.
- **Not in the table:**
  - Glue crawler runs (billed per DPU-hour, with a per-run minimum);
  - Athena ($5 per TB scanned, capped at 1 GiB per query by the workgroup);
  - ECR storage (~1 GB image).

  All of them are small at demo volume.
- **Why no NAT gateway:** it would cost $0.045/h plus $0.045/GB. A NAT gateway in each of the
  two AZs costs more than the five endpoints, and the pipeline does not need internet egress.

## Prerequisites

- AWS account and CLI v2 credentials with admin rights for the first apply (a sandbox
  account is ideal), and a region where MSK Serverless and Managed Flink are available.
- Terraform ≥ 1.9 (developed with 1.17), Docker, JDK 11+ and Maven, and
  [uv](https://docs.astral.sh/uv/). On Windows, use WSL2 for the bash scripts.

## Deploy a demo session (≈ 30 min, ≈ $1)

```bash
# 0. artifacts (also run by CI): Flink zip, Spark zip + jar, checked against Terraform
infra/artifacts/package.sh

cd infra/terraform/envs/dev
cp terraform.tfvars.example terraform.tfvars      # set budget_emails / alert_emails
terraform init

# 1. foundation only (safe to leave)
terraform apply

# 2. runtime on (MSK takes a few minutes)
terraform apply -var runtime_enabled=true

# 3. tools image -> ECR, then point the task definition at it
cd ../../../..
infra/scripts/push_image.sh                        # prints the tag
terraform -chdir=infra/terraform/envs/dev apply -var runtime_enabled=true -var image_tag=<tag>

# 4. topics, then start Flink
infra/scripts/run_task.sh python -m tools.create_topics
terraform -chdir=infra/terraform/envs/dev apply -var runtime_enabled=true \
  -var image_tag=<tag> -var flink_running=true

# 5. produce + verify against the ground truth, inside the VPC
infra/scripts/run_task.sh sh -c "python -m generator --sink kafka --policies 2000 --seed 42 \
  --labels-out /tmp/labels.jsonl --summary-out /tmp/summary.json \
  && python -m tools.verify_run --labels /tmp/labels.jsonl --summary /tmp/summary.json"

# 6. lake refresh (all,dq) on EMR Serverless, then the crawler registers the tables
infra/scripts/run_lake.sh
# Athena, workgroup claims-dev:  SELECT * FROM claims_dev.fact_claim LIMIT 10;

# 7. back to foundation only: stops the meter
terraform -chdir=infra/terraform/envs/dev apply -var runtime_enabled=false
# or remove everything:  terraform -chdir=infra/terraform/envs/dev destroy
```

Messages and alarms:
- The Flink job logs to `/aws/kinesis-analytics/claims-dev`, the tools to `/ecs/claims-dev-tools`.
- Alarms carry the Prometheus alert names (`claims-dev-DlqRateHigh`, ...), so
  [docs/runbook.md](../docs/runbook.md) applies as is.

## Verified without an AWS account (CI job `terraform`)

```bash
make tf-check    # fmt -check, validate, tflint (AWS ruleset), terraform test
```

- `tests/stack.tftest.hcl`, mocked provider:
  - nothing billed by default; 5 endpoints when the runtime is on;
  - the Flink runtime properties the job parses (`msk-iam`, `glue`, `KinesisAnalytics`, exactly-once);
  - the registered schema is the repo's `.avsc` with BACKWARD compatibility;
  - 7 alarms; private tasks; a single AZ is rejected.
- `tests/iam.tftest.hcl`, real provider offline: least privilege on the rendered policies.
  - Flink reads exactly one topic, never writes it, and its transactional ids are scoped to
    `claims-rules-*`.
  - Spark only reads the output topics.
  - The producer has `WriteDataIdempotently`.

## Known gaps (to check on the first real deploy)

- **Kafka transactions on MSK Serverless.** AWS documents no transaction limits for
  Serverless. If the Flink sinks fail to initialise transactions, set
  `delivery_guarantee = "at-least-once"`. Results stay correct: Flink deduplicates on
  `event_id` and Silver MERGEs on it.
- **Delta jars on EMR.** `delta_jars` defaults to the EMR release paths
  (`/usr/share/aws/delta/lib/delta-spark.jar`, `delta-storage.jar`). If the job cannot find
  Delta classes, list the release's jar directory and adjust the variable.
- **Metric names used by alarms.** The MSF metrics are `downtime`, `fullRestarts`,
  `numberOfFailedCheckpoints` and `lastCheckpointDuration`. The MSK Serverless metric is
  `MaxOffsetLag` by consumer group and topic. Confirm them in CloudWatch after the first
  run.

## Pricing sources

- [Amazon MSK pricing](https://aws.amazon.com/msk/pricing/)
- [Managed Service for Apache Flink pricing](https://aws.amazon.com/managed-service-apache-flink/pricing/)
- [Amazon EMR pricing (EMR Serverless)](https://aws.amazon.com/emr/pricing/)
- [AWS Fargate pricing](https://aws.amazon.com/fargate/pricing/)
- [AWS PrivateLink pricing](https://aws.amazon.com/privatelink/pricing/)
- [Amazon VPC pricing (NAT gateway)](https://aws.amazon.com/vpc/pricing/)
