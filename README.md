# insurance-claims-streaming

Real-time insurance claims pipeline: synthetic policy/claim events → **Kafka (Avro + Schema
Registry)** → **Flink** (dedup, event-time ordering, stateful fraud rules, DLQ,
exactly-once) → **Spark → Delta Lake** medallion (next phase). Runs locally with Docker
Compose. Every run is checked automatically against the generator's ground truth.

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
    V -.next phase.-> S[Spark → Delta<br/>Bronze/Silver/Gold]
```

> 🚧 Phases 1–3 done (rules engine, event contract + generator, Flink job on Docker).
> Next: Spark → Delta.

## Quickstart (Docker, ~5 min the first time)

Requires Docker (Desktop) with about 4 GB of RAM.

```bash
make demo          # up → submit job → produce 4.8k events → verify against ground truth
make chaos         # on a fresh stack: kill -9 the TaskManager mid-stream, verify again
make down
```

On Windows without `make`, run `powershell -ExecutionPolicy Bypass -File scripts/demo.ps1`.

| UI | URL |
|---|---|
| Flink Web UI | http://localhost:8081 |
| Redpanda Console (topics, messages, schemas) | http://localhost:8080 |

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

## Delivery guarantees

| Hop | Guarantee | How |
|---|---|---|
| generator → raw | at-least-once | idempotent producer, `acks=all`. App-level resends still happen. |
| raw → Flink state | exactly-once | offsets in checkpoints (10 s) |
| duplicates (`event_id`) | removed | keyed dedup, TTL 7 days |
| Flink → output topics | exactly-once | Kafka transactions committed on checkpoint, `read_committed` |

Proven by `make chaos` (`kill -9` of the TaskManager mid-stream, same output as the clean
run). The design and the four bugs the e2e runs found are in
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
payloads). `claims_job.py` is the PyFlink wiring.

## Tests

```bash
uv sync && make check   # ruff + mypy --strict + 100 unit tests (~97% coverage)
make test-flink         # real PyFlink pipeline on a local mini-cluster (JVM + Python 3.11)
```

- **Unit tests** cover the rules, the Avro decoding (including schema evolution v1 ← v2),
  the ordering and late logic, and a **full job simulation** without a JVM that is checked
  against the ground truth.
- **The contract test** feeds the generator's output to the rules engine: 100% recall on
  injected fraud, and less than 1% false positives on legit claims.
- **The integration test** runs the PyFlink pipeline (state, TTL, timers, side outputs)
  on a mini-cluster.
- **CI** runs three jobs: unit tests, the Flink integration test, and an e2e run of the
  Docker stack.

## Known limitations

- Alert latency is the out-of-orderness bound (60 min of event time) plus one checkpoint.
  That is the trade-off for deterministic stateful rules.
- Watermarks come from Kafka timestamps, so producers must set them to `event_time`, and
  future-dated records must be rejected at the broker (`log.message.timestamp.after.max.ms`).
- Output topics are JSON, not Avro. That keeps PyFlink simple; the schema is documented in
  `flink_jobs/core/serialize.py`.
- The demo compresses a year into ~10 s, so few events end up behind the watermark in the
  e2e run. The late path is covered by the unit and simulation tests.

## Roadmap

- [x] Phase 1: Rules engine + unit tests + CI
- [x] Phase 2: Avro schema + semantic validation + synthetic generator with ground truth
- [x] Phase 3: Docker Compose (Redpanda, Schema Registry, Flink) + PyFlink job, exactly-once, chaos test
- [ ] Phase 4: Spark → Delta Bronze/Silver (MERGE) → Gold (Kimball)
- [ ] Phase 5: data quality checks + observability (Prometheus/Grafana)
- [ ] Phase 6: Terraform (AWS: MSK Serverless, Managed Flink, EMR Serverless) + cost notes
