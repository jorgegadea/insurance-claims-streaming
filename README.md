# insurance-claims-streaming

Real-time insurance claims pipeline: synthetic policy/claim events → **Kafka (Avro)** →
**Flink** (validation, dedup, stateful fraud rules, DLQ) → **Spark Structured Streaming** →
**Delta Lake** medallion (Bronze/Silver/Gold) on S3. Runs locally with Docker Compose and
deploys to AWS (MSK Serverless, Managed Flink, EMR Serverless) with Terraform.

> 🚧 Work in progress. Phases 1–2 done (rules engine, event contract, generator); see roadmap.

## Quickstart

```bash
uv sync
make check      # ruff + mypy --strict + pytest with coverage
make generate   # data/sample/events.jsonl + labels.jsonl (ground truth)
```

## Event contract

One topic `insurance.events.raw`, **key = `policy_id`** (per-policy ordering), Avro schema
[`insurance_event.v1.avsc`](schemas/insurance_event.v1.avsc): envelope + `PolicyPayload | ClaimPayload`
union, `decimal(12,2)` money, `timestamp-millis` event time. Schema Registry, BACKWARD
compatibility. Why: [ADR 0002](docs/adr/0002-event-contract-single-topic-avro.md).

Validation happens in two layers. Avro checks the **structure** and `rules_engine.mapping`
checks the **semantics**. A semantic failure raises `InvalidEventError(reason)`, and `reason`
is the stable code written to the DLQ.

## Synthetic data generator

`python -m generator --help`. Deterministic per seed. Simulates one year of auto/home/health
policies (coverage upgrades, Poisson claim arrivals, lognormal amounts, claim lifecycles) and
injects **business fraud** and **transport faults**:

| Injected | Pipeline component that must handle it |
|---|---|
| early claim, amount > coverage, round amounts, claim outside policy period, claim bursts, unknown policy | rules engine (Flink) |
| duplicates: producer retry (seconds) and replay (hours), same `event_id` | Flink dedup on `event_id` |
| late events: exponential lateness (mean 30 min, long tail) | watermarks + allowed lateness, side output |
| corrupt bytes / JSON from a misconfigured producer | deserialization error → DLQ |
| schema-valid but invalid: negative amount, payload mismatch, end < start | `mapping` → DLQ |

**Ground truth is written out-of-band** (`labels.jsonl`: labels + rule ids that should fire)
and never travels in the Kafka record. A contract test runs the clean stream through the
engine: **100% of injected fraud is detected, and < 1% of legit claim events are false
positives**. With 2,000 policies, 2 of 2,122 legit claim events trip a rule (an organic cluster
of claims).

## Rules engine

Pure-Python package (`rules_engine/`), no Flink/Spark imports. See
[ADR 0001](docs/adr/0001-rules-engine-decoupled-from-flink.md).

| Rule | Type | Severity | What it catches |
|---|---|---|---|
| `claim_outside_policy_period` | stateful (policy snapshot) | high | claim on unknown policy or outside coverage dates |
| `claim_exceeds_coverage` | stateful (policy snapshot) | high | amount > coverage limit × tolerance |
| `high_claim_frequency` | stateful (claim history) | medium | > N claims per policy in X days |
| `early_claim` | stateful (policy snapshot) | medium | claim within N days of policy start |
| `suspicious_round_amount` | stateless | low | large exact multiples (e.g. 5,000.00) |

Decision: worst failed severity → `ACCEPT` / `FLAG` (≥ low) / `REJECT` (≥ high).
Rules live in versioned YAML (`rules_engine/config/rules.yaml`); `rule_id` + `rule_version`
travel with every result downstream.

## Roadmap

- [x] Phase 1: Rules engine + unit tests + CI
- [x] Phase 2: Avro schema + semantic validation + synthetic generator with ground truth
- [ ] Phase 3: Docker Compose (Redpanda/Kafka, Schema Registry, Flink, MinIO) + PyFlink job
- [ ] Phase 4: Spark → Delta Bronze/Silver (MERGE) → Gold (Kimball)
- [ ] Phase 5: Integration tests (testcontainers) + data quality checks
- [ ] Phase 6: Terraform (AWS) + cost notes + "what I'd do in production"
