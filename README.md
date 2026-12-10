# insurance-claims-streaming

Real-time insurance claims pipeline: synthetic policy/claim events → **Kafka (Avro)** →
**Flink** (validation, dedup, stateful fraud rules, DLQ) → **Spark Structured Streaming** →
**Delta Lake** medallion (Bronze/Silver/Gold) on S3 — runnable locally with Docker Compose,
deployable to AWS (MSK Serverless, Managed Flink, EMR Serverless) with Terraform.

> 🚧 Work in progress. Phase 1 (rules engine) done; see roadmap below.

## Quickstart (rules engine)

```bash
uv sync
make check      # ruff + mypy --strict + pytest with coverage
```

## Rules engine

Pure-Python package (`rules_engine/`), no Flink/Spark imports — see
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

- [x] Phase 1 — Rules engine + unit tests + CI
- [ ] Phase 2 — Avro schemas + synthetic event generator (late, duplicate, malformed events)
- [ ] Phase 3 — Docker Compose (Redpanda/Kafka, Schema Registry, Flink, MinIO) + PyFlink job
- [ ] Phase 4 — Spark → Delta Bronze/Silver (MERGE) → Gold (Kimball)
- [ ] Phase 5 — Integration tests (testcontainers) + data quality checks
- [ ] Phase 6 — Terraform (AWS) + cost notes + "what I'd do in production"
