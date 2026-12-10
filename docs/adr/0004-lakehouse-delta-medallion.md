# ADR 0004: Lakehouse with Spark + Delta Lake, medallion, Kimball Gold

- Status: accepted
- Date: 2026-12-10

## Context
Flink's output topics (ADR 0003) must land in an analytical store. That store has to survive
replays and late events, give finance/fraud a dimensional model, and map 1:1 to AWS
(S3 + EMR Serverless + Glue) without rewriting the code.

## Decision

**Engine and versions.** Spark 4.1.1 + Delta Lake 4.2.0: exactly what Amazon EMR
`emr-spark-8.1.0` (LTS, Sep 2026) ships, and what EMR Serverless runs in ADR 0006. (EMR 8.2
moved to Spark 4.1.3, but the `delta-spark` 4.2.0 pip package pins `pyspark <= 4.1.1`.) Jars are
baked into the image with SHA-1 verification, so nothing is resolved from Maven at runtime.

**Layers** (`spark_jobs/`):

| Layer | Tables | How | Idempotency |
|---|---|---|---|
| Bronze | `validated`, `alerts`, `late`, `dlq` | Kafka `read_committed` → Delta append, one table per topic, raw JSON + Kafka lineage | Structured Streaming checkpoint + Delta streaming sink (txn per batch) |
| Silver | `events` | typed (explicit schema, `decimal(12,2)`), insert-only MERGE on `event_id` | replay = no-op |
| Silver | `claims` | current state per claim, MERGE with **commutative** rules | order- and batch-independent |
| Silver | `alerts` | insert-only MERGE on `alert_id` | replay = no-op |
| Gold | `dim_date`, `dim_policy` (SCD2), `fact_claim`, `agg_*` | batch, full rebuild, atomic Delta overwrite | rebuild = same result |

**Silver claims merge.** A claim's state is assembled from events that can arrive late,
out of order, or twice: `foreachBatch` is at-least-once. Every column follows a
commutative rule:
- opening fields come from the *earliest* `claim_opened`;
- `status` and `last_event_time` come from the *latest* event by **event time**;
- the amount comes from the latest event that carries one;
- `closed_at` is `greatest()`, and `paid_amount` is `coalesce()`.

So any arrival order, any micro-batch split, and any replay converge to the same row.
`tests/spark/test_silver.py` shuffles and splits the events, replays a batch, and asserts
equality. `make verify-lake` replays the whole Bronze into Silver on real data and checks
that nothing changes.

**Gold: Kimball star.**
- `dim_policy` is **SCD2**: one row per policy version (coverage upgrades), with
  `valid_from` / `valid_to` in event time and a hash surrogate key.
- `fact_claim` is an **accumulating snapshot**, one row per claim, linked to the policy
  version **as of the opening**.
- Two cases get special handling:
  - a claim dated before its policy's first version (early-arriving fact) takes the first
    version;
  - a claim on a policy that never existed goes to the **unknown member** (`policy_sk = -1`).
- `dim_date` has a `-1` "n/a" row, so open claims don't need null foreign keys.
- Aggregates: alerts per day and rule, claim KPIs per month and product, DLQ per day and
  reason.

**Storage.**
- **Local demo:** a Docker volume (`/lake`).
- **AWS:** `s3://` on EMR Serverless, with the same code and a different `LAKE_ROOT`.

## Delivery guarantees (continuing ADR 0003)

| Hop | Guarantee | How |
|---|---|---|
| Flink output → Bronze | exactly-once | `read_committed` (only committed Flink transactions) + streaming checkpoint + Delta sink |
| Bronze → Silver | effectively-once | at-least-once `foreachBatch` + idempotent, commutative MERGE |
| Silver → Gold | deterministic | full rebuild, atomic overwrite |

## Evidence (`make demo`)
- Bronze 4,731 rows with 4,731 distinct ids (no duplicates).
- `silver.events` = 4,731; `silver.claims` = 919 = `fact_claim`.
- Replaying all of Bronze into Silver leaves it unchanged.
- 95 alerts, one for each non-accepted event. Per-rule counts match the Kafka verifier.
- Ground truth: the 90 injected frauds arrive flagged; the 10 orphan claims sit on the
  unknown member.

## Why Delta and not Iceberg
Both would do the job. Delta wins *here* for three reasons:
1. Merge-heavy CDC-style upserts work out of the box (`MERGE`, Change Data Feed for an
   incremental Gold later), and `DeltaTable` has a mature Python API.
2. A single engine (Spark) writes, so Iceberg's multi-engine strength is not needed yet.
3. The EMR LTS line ships Delta 4.2, and EMR 8.2 adds concurrent writes to the same Delta
   table on S3 from multiple clusters. That removes the classic "single writer per table
   on S3" limitation.

**Revisit if** Flink writes the lake directly (the Flink Iceberg sink is more mature than
Flink→Delta), Athena/Trino/Snowflake become first-class readers, or Glue/Lake Formation
governance favours Iceberg.

## Consequences
- \+ Replays, late events and crashes cannot corrupt Silver; correctness is tested, not
  assumed.
- \+ Gold is a classic star schema that BI tools and analysts understand.
- − Gold is fully rebuilt (fine for thousands to millions of rows). At scale it would be
  incremental from Silver's Change Data Feed, with MERGE into the fact.
- − SCD2 is derived from event time. A very late `policy_updated` rewrites history on the
  next rebuild. That is correct by event time, but past reports change, which is
  acceptable for an analytical model but has to be stated.
- − Local mode is one JVM with two cores. It proves semantics, not throughput.
- − Small files: Bronze micro-batches produce many small Parquet files. In production run
  `OPTIMIZE`, or use liquid clustering on `event_id`/`policy_id`, plus `VACUUM` within the
  retention policy.
- − Local storage is not S3. MinIO stopped publishing free images in 2025. An S3 emulator
  would test only S3A config, not S3 semantics. The S3-specific risks (commit protocol,
  concurrent writers) are handled by EMR/Delta on AWS and documented here.

## Alternatives considered
- **Flink → Iceberg directly** (no Spark): one engine less, but the stateful rules job
  would also own lake maintenance, and Python support for the Flink Iceberg sink is thin.
- **Spark reading raw and re-running the rules:** this duplicates logic and breaks the
  single source of truth (the decision is taken once, in Flink, and stored with
  `rule_version`).
- **Gold as streaming:** the aggregates and SCD2 need full history; batch rebuild is
  simpler and deterministic.
