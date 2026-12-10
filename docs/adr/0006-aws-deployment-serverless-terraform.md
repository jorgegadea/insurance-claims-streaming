# ADR 0006: AWS deployment: serverless services, same code, Terraform with an off switch

- Status: accepted
- Date: 2026-12-10

## Context
The local stack (ADRs 0001–0005) proves the semantics. The AWS version has to show the same
pipeline on managed services. It must not fork the code, must be cheap to keep in a
personal account, and must be checkable in CI without an AWS account.

## Decision

**Services: one managed equivalent per local component.**

| Local | AWS | Why this one |
|---|---|---|
| Redpanda | MSK Serverless | Kafka API, no brokers to size, IAM auth only |
| Redpanda Schema Registry | Glue Schema Registry | managed, IAM, compatibility enforced; no server to run |
| Flink (Docker) | Managed Service for Apache Flink, `FLINK-1_20` | same Flink and Python 3.11 as locally |
| Spark + Delta (Docker) | EMR Serverless `emr-spark-8.1.0` | Spark 4.1.1 + Delta 4.2.0: the exact versions tested locally |
| Docker volume | S3 (lake bucket) | |
| Prometheus alerts | CloudWatch alarms → SNS | same alert names, same runbook |
| `tools` container | ECS Fargate task (same image, ECR) | MSK Serverless is private: tools must run inside the VPC |
| — | Glue Data Catalog + Athena | SQL on Silver/Gold without a cluster |

**Same code: switches, not forks.** Differences sit behind three switches in `clients/`:
- wire format: Confluent locally vs Glue's 18-byte header on AWS (`clients/wire.py`, a
  Strategy shared by the producer and the job's decoder);
- registry: REST vs boto3, behind one interface (`clients/registry.py`);
- Kafka auth: plaintext vs MSK IAM, for librdkafka (OAUTHBEARER token callback) and for Java
  clients (`AWS_MSK_IAM`) (`clients/kafka.py`).

The Flink job reads its flags from the Managed Flink runtime properties when there is no
command line (`flink_jobs/core/runtime_config.py`). Custom metrics go under the
`KinesisAnalytics` group, the only one the service forwards to CloudWatch.

**Network: private only, no NAT.** Everything the workloads call is in the VPC (MSK) or
behind endpoints: S3 through a gateway endpoint (free); glue, logs, ecr.api, ecr.dkr and sts
through interface endpoints in one AZ. A NAT gateway would cost about as much as all five
endpoints, and it would open an internet egress path that the pipeline does not need.

**Cost control in the design, not only in a budget.**
- `runtime_enabled = false` (the default) destroys the billed layer: MSK, endpoints,
  Flink, EMR, the tools task and the alarms. Storage, registry, catalog and budget stay.
  That costs cents a month (infra/README.md has the numbers).
- `flink_running` and `lake_schedule_enabled` are separate switches, also off by default.
- EMR Serverless has no pre-initialized capacity, auto-stops after 5 minutes and uses small
  workers. Athena has a 1 GiB per-query scan cap. An AWS Budget alerts on actual and
  forecast spend.

**Artifacts are built and checked before Terraform sees them.**
`infra/artifacts/package.sh` builds:
- the Flink zip: entry point, one dependency jar, and `site-packages` with manylinux
  CPython 3.11 wheels;
- the Spark zip and jar.

`check_artifacts.py` then checks each artifact against the paths Terraform passes to the
services. For example, the zip must contain the `jarfile` named in the run options, and the
jar must contain the `kafka` table factory.

**The dependency jar is not the local connector jar.** `flink-sql-connector-kafka` relocates
`kafka-clients`. The MSK IAM callback handler implements the *unshaded* Kafka interface, so
the jar is built from the plain connector, `kafka-clients` and `aws-msk-iam-auth`, shaded
without relocation. Locally the whole e2e suite passes with that jar in place of the
connector, so it is known to work for the SQL source, the transactional sink and zstd.

The Spark jar bundles only what the EMR release lacks: the Kafka source, `kafka-clients`,
`commons-pool2` and the IAM classes. Two AWS SDK versions on one classpath end in
`NoSuchMethodError`, so the SDK is left to the release.

**Verification without an account.** In CI:
- `terraform fmt`, `validate` and tflint with the AWS ruleset;
- `terraform test`, which plans and mock-applies the stack. It asserts the switches (no billed
  resource by default), the runtime properties the job expects, the schema contract
  (repo `.avsc`, BACKWARD), and least privilege on the rendered role policies. For
  example, the job may read exactly one topic and must never write to it, transactional
  ids are scoped to the job's prefix, and the lake roles never write to Kafka.

## Consequences

- A demo session costs about a dollar an hour, and forgetting it costs about $800 a month.
  That is why the switches default to off, and why the budget alert exists.
- **Not verified until a real deploy:**
  - Kafka transactions (EXACTLY_ONCE sinks) on MSK Serverless. If they are not supported,
    `delivery_guarantee = "at-least-once"` keeps results correct, because the dedup and
    the Silver MERGE are keyed on `event_id`.
  - The Delta jar paths of the EMR release.
  - The CloudWatch names of the MSF and MSK metrics used by the alarms.

  Each one is a variable, so it can be fixed without touching code.
- Glue schema version ids are UUIDs, so they change across registries. Replaying raw bytes
  from one deployment into another needs the same registry or a re-encode
  (`tools/dlq_replay.py` re-encodes repaired records).
- Topics are created by a task (`tools/create_topics.py`), not by Terraform: the AWS
  provider has no MSK topic resource. A unit test keeps the AWS topic list equal to the
  docker-compose one.

## Alternatives considered

- **MSK provisioned (2 × t3.small):** cheaper per hour than Serverless, but brokers to size
  and patch, and it is not what a team would start with today.
- **Karapace on Fargate instead of Glue:** keeps the Confluent wire format, so the code would
  need no switch. But it is one more service to run, secure and pay for, and the switch is
  50 lines.
- **Spark on EMR on EC2 or Glue jobs:** EMR on EC2 keeps a cluster to manage. Glue 5 lags the
  Spark/Delta versions tested here.
- **Kinesis Data Streams instead of Kafka:** a different API and no transactions, so it would
  rewrite ADR 0003.
