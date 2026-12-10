# insurance-claims-streaming

[![ci](https://github.com/jorgegadea/insurance-claims-streaming/actions/workflows/ci.yml/badge.svg)](https://github.com/jorgegadea/insurance-claims-streaming/actions/workflows/ci.yml)

Real-time insurance claims pipeline: synthetic policy/claim events → **Kafka (Avro + Schema
Registry)** → **Flink** (dedup, event-time ordering, stateful fraud rules, DLQ,
exactly-once) → **Spark → Delta Lake** medallion with a **Kimball** Gold layer. Runs locally
with Docker Compose, and on AWS (MSK Serverless, Managed Flink, EMR Serverless) through
Terraform with the same code. Every run is checked automatically against the generator's
ground truth, both in Kafka and in the lake.

```mermaid
flowchart LR
    G[generator<br/>fraud + faults] -->|Avro, key=policy_id| R[(insurance.events.raw)]
    SR[[Schema Registry]] -.-> G
    R --> P[Parse<br/>Confluent Avro + semantics]
    SR -.-> P
    P -->|poison / invalid| DLQ[(insurance.events.dlq)]
    P --> D[Dedup<br/>keyBy event_id]
    D --> E[Rules<br/>keyBy policy_id<br/>event-time buffer]
    E --> V[(insurance.events.validated)]
    E --> A[(insurance.alerts)]
    E --> L[(insurance.events.late)]
    V --> B[Bronze<br/>Delta, append]
    A --> B
    DLQ --> B
    L --> B
    B -->|foreachBatch MERGE<br/>idempotent| SV[Silver<br/>events · claims · alerts]
    SV -->|rebuild| GD[Gold<br/>dim_policy SCD2 · fact_claim · aggs]
```

> Phases 1–6 done: rules engine, event contract + generator, Flink job, Spark/Delta
> lakehouse, observability + data quality + DLQ operations, and the AWS deployment in
> Terraform ([infra/README.md](infra/README.md)).

## Quickstart (Docker, ~10 min the first time)

Requires Docker (Desktop) with about 6 GB of RAM. The first run builds two images: Flink
and Spark, about 1.5 GB each.

```bash
make demo          # up → Flink job → 4.8k events → verify Kafka, metrics → lake → verify lake, DQ
make sql Q="SELECT * FROM gold_agg_claims_monthly ORDER BY year_month, product"
make chaos         # on a fresh stack: kill -9 the TaskManager mid-stream, verify again
make dlq-replay    # DLQ triage (dry run); APPLY=1 replays the repairable records
make down
```

On Windows without `make`, run `powershell -ExecutionPolicy Bypass -File scripts/demo.ps1`.

| UI | URL |
|---|---|
| Flink Web UI | http://localhost:8081 |
| Redpanda Console (topics, messages, schemas) | http://localhost:8080 |
| Grafana (dashboard *Insurance claims pipeline*) | http://localhost:3000 |
| Prometheus (targets, alert rules) | http://localhost:9090 |

The job running in the Flink UI: parse + DLQ, dedup keyed by `event_id`, and rules keyed by
`policy_id` with four exactly-once sinks. The low watermark is per partition.

![Flink job graph](docs/img/flink-job-graph.png)

An alert in Redpanda Console. Note `Transactional: true`: it was written inside a Kafka
transaction that Flink committed on a checkpoint. It carries the rule, its version and the
reason.

![Alert message](docs/img/alert-message.png)

<details><summary>Topics after a run</summary>

![Redpanda topics](docs/img/redpanda-topics.png)

</details>

Output of `make demo` (and of `make chaos`, which is identical):

```
== pipeline vs ground truth ==
validated: 4722/4734 unique  (dups leaked: 0, still buffered: 12)
decisions: {'accept': 4627, 'reject': 30, 'flag': 65}
dlq: 24/24 by reason {'invalid_policy_period': 5, 'not_confluent_avro': 11, 'negative_amount': 5, 'payload_type_mismatch': 3}
fraud recall: 90/90 overall, 86/86 on policies without late events
alerts: 95 by rule {'early_claim': 11, 'claim_outside_policy_period': 22, ...}
OK
```

"Still buffered" counts the events newer than the last watermark. They wait for event time
to advance, which stops when the producer does.

Output of `make verify-lake`:

```
  [ok] bronze has no duplicates (Flink exactly-once + read_committed): 4731 rows / 4731 ids
  [ok] silver.events = distinct bronze events: 4731
  [ok] silver.claims = one row per claim: 919
  [ok] replaying all bronze into silver changes nothing
  [ok] gold.fact_claim = silver.claims: 919
  [ok] dim_policy: exactly one current version per policy
  [ok] every non-accepted event has an alert: 95 flagged / 95 alerts
  [ok] ground truth: injected fraud reaches silver flagged: 90/90
  [ok] ground truth: unknown-member claims = orphan claims: 10 policies
OK
```

## Delivery guarantees

| Hop | Guarantee | How |
|---|---|---|
| generator → raw | at-least-once | idempotent producer, `acks=all`. App-level resends still happen. |
| raw → Flink state | exactly-once | offsets in checkpoints (10 s) |
| duplicates (`event_id`) | removed | keyed dedup, TTL 7 days |
| Flink → output topics | exactly-once | Kafka transactions committed on checkpoint, `read_committed` |
| output topics → Bronze | exactly-once | `read_committed` + Structured Streaming checkpoint + Delta sink |
| Bronze → Silver | effectively-once | at-least-once `foreachBatch` + idempotent, commutative MERGE |
| Silver → Gold | deterministic | full rebuild, atomic Delta overwrite |

Proven by `make chaos` (`kill -9` of the TaskManager mid-stream, same output as the clean
run) and by the lake check that replays all of Bronze into Silver without changing it. The
design and the four bugs the e2e runs found are in
[ADR 0003](docs/adr/0003-flink-job-event-time-exactly-once.md).

## Decisions (ADRs)

- [0001](docs/adr/0001-rules-engine-decoupled-from-flink.md): rules engine as pure Python,
  decoupled from Flink. State is reached through a `RuleContext`, rules are versioned YAML.
- [0002](docs/adr/0002-event-contract-single-topic-avro.md): one topic keyed by
  `policy_id` (per-policy ordering), Avro union payload, `decimal(12,2)`, BACKWARD
  compatibility. Ground truth is kept out-of-band.
- [0003](docs/adr/0003-flink-job-event-time-exactly-once.md): raw bytes with our own
  decoder (poison → DLQ), dedup then an event-time ordering buffer per policy. Late data
  is processed and flagged, never dropped. Watermarks are per Kafka partition at the
  source. Sinks are exactly-once.
- [0005](docs/adr/0005-observability-and-data-quality.md): Prometheus metrics with
  labelled business counters, alerts and dashboard as code, metrics verified against the
  ground truth in CI, declarative data quality with history, and DLQ triage/replay.
- [0004](docs/adr/0004-lakehouse-delta-medallion.md): Spark 4.1.1 + Delta 4.2.0, exactly
  what Amazon EMR `emr-spark-8.1.0` (LTS) ships. Silver uses commutative MERGEs (order- and
  replay-independent); Gold is a Kimball star. The ADR explains why Delta and not Iceberg.
- [0006](docs/adr/0006-aws-deployment-serverless-terraform.md): AWS on serverless
  services with the same code behind three switches (wire format, registry, Kafka auth),
  private VPC without NAT, a runtime layer that is off by default, and Terraform verified in
  CI without an account (mocked plans + least-privilege assertions on the IAM policies).

## Components

**Generator** (`python -m generator --help`). It is deterministic per seed and simulates a
year of auto/home/health policies. It injects business fraud and transport faults:

| Injected | Handled by |
|---|---|
| early claim, amount > coverage, round amounts, claim outside period, claim bursts, unknown policy | rules (alerts) |
| duplicates: retry (seconds) and replay (hours), same `event_id` | Flink dedup |
| late events: exponential lateness, long tail | watermark buffer / `late` topic |
| corrupt bytes, JSON from a misconfigured producer | DLQ `stage=deserialize` |
| schema-valid but invalid: negative amount, payload mismatch, end < start | DLQ `stage=validate` |

**Rules engine** (`rules_engine/`). Pure Python, the same code in tests, in Flink and in
future backfills.

| Rule | State | Severity |
|---|---|---|
| `claim_outside_policy_period` | policy snapshot | high |
| `claim_exceeds_coverage` | policy snapshot | high |
| `high_claim_frequency` (> 3 per 30 days) | claim history | medium |
| `early_claim` (< 15 days after start) | policy snapshot | medium |
| `suspicious_round_amount` | none | low |

Every valid event goes to `validated` with its `decision` (`accept`/`flag`/`reject`) and the
failed rules (`rule_id` + `rule_version`). `flag` and `reject` events also go to `alerts`.

**Flink job** (`flink_jobs/`). `core/` is pure Python (decoder, state, ordering processor,
payloads, runtime config). `claims_job.py` is the PyFlink wiring.

**Clients** (`clients/`). Kafka and schema-registry connectivity shared by the producer, the
job and the tools. These switches are the only difference between the local stack and AWS:
- wire format: Confluent's 5-byte header or Glue's 18-byte header;
- registry: Redpanda REST or Glue via boto3;
- Kafka auth: plaintext or MSK IAM, for librdkafka and for Java clients.

**Lakehouse** (`spark_jobs/`, `python -m spark_jobs {all,check,dq,sql}[,...]`):

| Layer | Table | Grain / key | Notes |
|---|---|---|---|
| Bronze | `validated`, `alerts`, `late`, `dlq` | one row per Kafka record | raw JSON + topic/partition/offset, partitioned by ingest date |
| Silver | `events` | `event_id` | typed (`decimal(12,2)`), decision + failed rules |
| Silver | `claims` | `claim_id` | current state; the MERGE gives the same result in any order |
| Silver | `alerts` | `alert_id` | |
| Gold | `dim_policy` | `policy_sk` | **SCD2** (coverage upgrades), `-1` unknown member |
| Gold | `dim_date` | `date_key` yyyymmdd | `-1` = n/a (open claims) |
| Gold | `fact_claim` | `claim_id` | accumulating snapshot, policy version as of the opening |
| Gold | `agg_claims_monthly`, `agg_alerts_daily`, `agg_dlq_daily` | | KPIs, alerts per rule, DLQ per reason |

```sql
-- make sql Q="..."   (views: bronze_*, silver_*, gold_*)
SELECT p.product, count(*) AS claims, round(avg(f.days_to_close), 1) AS avg_days,
       sum(cast(f.is_flagged AS int)) AS flagged
FROM gold_fact_claim f JOIN gold_dim_policy p USING (policy_sk)
GROUP BY p.product
--  auto 444 | 27.4 | 40    health 279 | 26.3 | 14    home 186 | 26.1 | 31    unknown 10 | - | 10
```

## Operations: observability, data quality, DLQ

![Grafana dashboard](docs/img/grafana-dashboard.png)

- **Metrics.** Flink's Prometheus reporter provides restarts, checkpoints, backpressure,
  watermarks and source lag (`pendingRecords`). On top of that the job exports labelled
  business counters: DLQ records by `dlq_reason`, rule hits by `rule_id`, decisions and
  duplicates dropped.
- **Alerts** ([`alerts.yml`](observability/prometheus/alerts.yml)). Nine rules (job down,
  restart loop, checkpoints failing or slow, backpressure, lag, DLQ rate > 1%, a rule
  firing 3× its baseline, late events > 5%). Each one links to its entry in the
  **[runbook](docs/runbook.md)**.
- **`make verify-metrics`.** Checks that the dashboard numbers match the ground truth (8
  checks). Observability is tested in CI like everything else.
- **`make dq`.** Runs 26 declarative checks
  ([`quality.yaml`](spark_jobs/config/quality.yaml)) on Silver/Gold: keys, foreign keys,
  business invariants, SCD2 validity and plausibility. `error` fails the run and `warn`
  reports; results are kept in the `quality_results` Delta table.
- **`make dlq-replay`.** Triages the DLQ into `repair` (JSON from a misconfigured producer
  → Avro), `retry`, `review` (business errors, exported) and `drop`. With `APPLY=1` it
  re-produces the repairable records. It is idempotent: replayed events keep their
  `event_id`, so a second replay adds nothing.

```
== metrics vs ground truth ==                     == data quality ==
  [ok] parsed_records 4818 = emissions - malformed  26 checks: 25 passed, 1 warnings, 0 failed
  [ok] duplicates_dropped 84 = injected 84          (warn: no_future_dated_events, by design:
  [ok] dlq_records by reason = ground truth          the generator simulates all of 2026)
  [ok] alert records 95 = flag+reject decisions 95
  [ok] no paging alerts firing                    == DLQ triage: 24 records ==
                                                    repair 3 · drop 8 · review 13
```

## Tests

```bash
uv sync && make check   # ruff + mypy --strict + 107 unit tests (~97% coverage)
make test-flink         # real PyFlink pipeline on a local mini-cluster (JVM + Python 3.11)
make test-spark         # Silver/Gold on local Spark + Delta (JVM + Python 3.11)
```

- **Unit tests** cover the rules, the Avro decoding (including schema evolution v1 ← v2),
  the ordering and late logic, and a **full job simulation** without a JVM that is checked
  against the ground truth.
- **The contract test** feeds the generator's output to the rules engine: 100% recall on
  injected fraud, and less than 1% false positives on legit claims.
- **The integration test** runs the PyFlink pipeline (state, TTL, timers, side outputs)
  on a mini-cluster.
- **Spark tests** shuffle events, split them into random micro-batches and replay one:
  Silver claims must not change. They also check SCD2 validity, the as-of policy version,
  the unknown member and the absence of null foreign keys.
- **CI** runs four jobs: unit tests, Flink integration, Spark (including the DQ engine),
  and an e2e run of the full Docker stack (Kafka, metrics, lake and DQ checks).

## Deploy on AWS

```mermaid
flowchart LR
    T[ECS Fargate task<br/>generator · verifier · topics] -->|IAM, Glue wire format| M[(MSK Serverless)]
    GSR[[Glue Schema Registry]] -.-> T
    M --> F[Managed Flink<br/>same PyFlink job]
    GSR -.-> F
    F --> M
    M --> E[EMR Serverless<br/>spark_jobs all,dq]
    E --> S3[(S3 Delta lake)]
    S3 --> C[Glue Catalog] --> A[Athena]
    F -. metrics .-> CW[CloudWatch alarms] --> SNS[SNS]
```

`infra/terraform` deploys it. All of it runs in private subnets with no NAT gateway: S3 is
reached through a gateway endpoint, and Glue, CloudWatch Logs, ECR and STS through
interface endpoints. The billed layer is behind `runtime_enabled`, which is off by default.
A demo session costs **≈ $1.10/hour**, and leaving it on for a month would cost about $800,
which is why it is off by default and why there is a budget alert. The cost table, the deploy
steps and what is verified only on a real deploy are in [infra/README.md](infra/README.md).

The code doesn't fork for AWS: `clients/` switches the wire format (Confluent ↔ Glue), the
registry client, and Kafka auth (plaintext ↔ MSK IAM). The Flink job reads its flags from
the Managed Flink runtime properties. `make aws-package` builds the artifacts and checks
them against what Terraform tells the services to load. The whole local e2e suite also
passes with the Managed Flink dependency jar in place of the local Kafka connector.

## What I'd do in production

The demo proves the semantics, and Phase 5 adds the operational basics locally (metrics,
alerts, [runbook](docs/runbook.md), DQ and DLQ replay). Running this for real would add the
following.

**Monitoring and alerting (SLOs first).**
- **Freshness.** Watch consumer lag on `insurance.events.raw` (records and seconds) and the
  watermark lag (wall clock minus current watermark). Alert when it exceeds the
  out-of-orderness bound plus the checkpoint interval for more than 5 minutes.
- **Flink health.** Track checkpoint duration, size and failures, backpressure / busy
  time per operator, restarts, and state size per operator. A checkpoint failing twice in a
  row means transactions are piling up, so page someone.
- **Data health.** Alert on the DLQ rate by `reason` (a spike in `not_confluent_avro`
  usually means a misconfigured producer), the late-event rate, and alert volume per
  rule compared with its baseline (a rule that suddenly fires 10× is more often a bug than
  fraud).
- **Lake.** Watch streaming query progress (batch duration, input rows/s), the time since
  the last successful Gold build, and Delta table file counts.
- **Tooling.** Flink and Spark metrics to Prometheus (or CloudWatch on AWS), Grafana
  dashboards, and alerts routed to on-call. Logs as structured JSON with `event_id` /
  `policy_id` for tracing.

**Scaling.**
- Partitions are keyed by `policy_id`, so throughput scales with partitions. **Adding
  partitions remaps keys and breaks per-policy ordering** for in-flight data. Size the
  topic for ~2 years of growth, or migrate via a new topic and a dual-write cutover.
- Flink: parallelism ≤ partitions, RocksDB state backend with incremental checkpoints, and
  rescaling from savepoints. If Python UDF overhead dominates, port Parse/Dedup to
  Java/SQL and keep Python for the rules.
- Spark: EMR Serverless with autoscaling, liquid clustering on Silver keys, and scheduled
  `OPTIMIZE` / `VACUUM`.

**Operations.**
- **Deploys.** Upgrade jobs with stop-with-savepoint, then deploy and restore. Keep
  operator `uid`s stable (they already are). `PolicyState` is pickled, so a change to it
  needs a state migration or a fresh start with replay.
- **Backfills and replays.**
  - Kafka retention is sized for the worst recovery window. For longer replays, rebuild
    from Bronze.
  - Silver MERGEs are idempotent, so replays are safe by construction.
  - Rule changes are applied going forward (`rule_version` is stored), with a batch
    backfill job reusing `rules_engine` when history must be re-evaluated.
- **DLQ reprocessing.** A tool to fix or replay DLQ records back to the raw topic after
  the producer bug is fixed. The DLQ keeps raw bytes plus partition/offset for this.
- **Runbook.** Steps for consumer lag growing, DLQ spike, checkpoint failures, a job
  restart loop, and the Registry being down (the job fails over by design).

**Security and governance.**
- MSK with IAM auth and TLS. No static credentials anywhere: IAM roles for Flink/EMR, and
  Secrets Manager for any third-party secret.
- Schema Registry with compatibility enforced in CI: producers register schemas only
  through the pipeline, and `auto.register.schemas=false`.
- Broker-side `log.message.timestamp.after.max.ms` to reject future-dated records,
  because they would poison watermarks (ADR 0003).
- Lake: Glue Data Catalog + Lake Formation permissions, PII tagging (none today: the
  generator emits no personal data on purpose), S3 encryption and lifecycle rules.

**Environments and delivery.** dev / staging / prod via Terraform workspaces or separate
state, CI deploying jobs with savepoint-based upgrades, and the e2e suite run against
staging before promotion.

## Known limitations

- Alert latency is the out-of-orderness bound (60 min of event time) plus one checkpoint.
  That is the trade-off for deterministic stateful rules.
- Watermarks come from Kafka timestamps, so producers must set them to `event_time`, and
  future-dated records must be rejected at the broker (`log.message.timestamp.after.max.ms`).
- Output topics are JSON, not Avro. That keeps PyFlink simple; the schema is documented in
  `flink_jobs/core/serialize.py`.
- The demo compresses a year into ~10 s, so few events end up behind the watermark in the
  e2e run. The late path is covered by the unit and simulation tests, and
  `make dlq-replay APPLY=1` exercises it end to end (replayed events arrive late).
- Locally there is no Alertmanager: alerts show in Prometheus and Grafana but are not
  routed to anyone.
- Gold is fully rebuilt, which is fine at this size. At scale it would be incremental from
  Silver's Change Data Feed.
- Locally the lake is a Docker volume, not S3: MinIO no longer publishes free images, and
  an emulator would not reproduce S3 semantics. On AWS, `LAKE_ROOT=s3://...` on EMR
  Serverless.
- The AWS stack is verified in CI with mocked and offline plans, not against a live account.
  [infra/README.md](infra/README.md#known-gaps-to-check-on-the-first-real-deploy) lists what
  only a real deploy can confirm: Kafka transactions on MSK Serverless (with an
  at-least-once fallback), the EMR Delta jar paths, and the CloudWatch metric names.

## Roadmap

- [x] Phase 1: Rules engine + unit tests + CI
- [x] Phase 2: Avro schema + semantic validation + synthetic generator with ground truth
- [x] Phase 3: Docker Compose (Redpanda, Schema Registry, Flink) + PyFlink job, exactly-once, chaos test
- [x] Phase 4: Spark → Delta Bronze/Silver (idempotent MERGE) → Gold (Kimball, SCD2)
- [x] Phase 5: observability (Prometheus/Grafana, alerts, runbook), data quality, DLQ replay
- [x] Phase 6: Terraform (AWS: MSK Serverless, Managed Flink, EMR Serverless, Glue, Athena, CloudWatch) + cost per hour
