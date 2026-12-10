# ADR 0005: Observability, data quality and DLQ operations

- Status: accepted
- Date: 2026-12-10

## Context
The pipeline is correct in tests (ADRs 0003 and 0004). In production it also has to tell
someone when it stops being correct: the job down or restarting, outputs not committed,
lag, a producer sending garbage, a rule misfiring, bad data reaching Gold. Every signal
must lead to an action.

## Decision

**Metrics** (Prometheus, scraped from Flink's native reporter):
- Platform metrics come for free: restarts, checkpoints (count, failures, duration),
  backpressure, per-operator watermarks, and source lag from the FLIP-33 standard
  `pendingRecords` plus the Kafka consumer's `records-lag-max`. They are taken from the
  Flink source, not the broker, so the same dashboards work on Redpanda, Kafka or MSK.
- Business counters are labelled:
  - `dlq_records{dlq_stage,dlq_reason}`, where each reason code is a different producer
    bug;
  - `rule_hits{rule_id}`, `decisions{decision}` and `duplicates_dropped`.
- **PyFlink constraint:** Python metrics updated inside `on_timer` are not reported, and
  most rule outputs are emitted from timers (the event-time buffer). The counters
  therefore live in small chained `MetricsTap` map operators on the output streams.
  Counters also only appear after their first increment, so queries use `or vector(0)`.

**Alerts as code** (`observability/prometheus/alerts.yml`): 9 rules, each with a severity
(`page` or `ticket`) and a link to its section in `docs/runbook.md`. Two expressions use
`max_over_time - min_over_time` instead of `increase()`, so that a single expected
startup event (the first checkpoint failing) is not extrapolated into a page.

**Dashboard as code** (`observability/grafana/build_dashboard.py` → JSON, provisioned):
job health → freshness → data health → internals.

**Observability is tested.** `make verify-metrics` checks that Prometheus agrees with the
generator's ground truth:
- parsed records and duplicates dropped;
- DLQ by reason;
- decisions, and alerts against flag+reject;
- rule hits covering every injected fraud;
- no paging alert firing.

A renamed metric, or a counter in the wrong operator, fails CI instead of leaving a
dashboard showing zeros.

**Data quality** (`spark_jobs/config/quality.yaml`, `make dq`):
- The checks are declarative: unique, not_null, accepted_values, range, relationship,
  condition and raw SQL.
- Each one renders to a single `count(*)` of violating rows, so it is readable and cheap
  to add.
- Severity `error` fails the run and `warn` reports.
- Results are appended to a Delta table (`quality_results`), which gives a history.
- The 26 checks cover keys, foreign keys, business invariants (the decision matches the
  failed rules, a paid amount only on paid claims), SCD2 validity and plausibility (the
  fraud flag rate).

**DLQ operations** (`make dlq-replay`): triage per reason into
`repair` / `retry` / `review` / `drop`. Dry run is the default, and the review/drop sets
are exported. Replays keep `event_id`, so they are idempotent through the Flink dedup.

## Evidence (local stack, `make demo`)
- Metrics: 8/8 checks against the ground truth. DLQ 11/5/5/3 by reason, 84 duplicates
  dropped, decisions 4636/65/30, rule hits 22/11/47/7/8, no alert firing.
- Data quality: 26 checks, 25 pass and 1 warning by design (`no_future_dated_events`:
  the generator simulates all of 2026).
- DLQ replay: the triage matches the injected faults (3 repair, 8 drop, 13 review). The
  first `--apply` adds 3 validated events, flagged late; a second `--apply` adds 0
  (dedup).

## What the work found
1. Rule and decision counters were missing from Prometheus, because PyFlink does not
   report metrics updated in timer callbacks. Fixed with the `MetricsTap` operators.
2. `CheckpointsFailing` paged on a healthy job: one expected startup failure, extrapolated
   by `increase()`. Fixed with max-min over the window.
3. The verifier read alert state from the `ALERTS` series and saw a stale "firing"
   sample within the 5-minute lookback. Fixed by reading the live state from
   `/api/v1/alerts`.
4. `make down` kept the lake volume, because the profile-only `spark` service was outside
   `down`. On the next demo, Spark's Kafka checkpoint pointed at offsets of a deleted
   topic, and it failed with "Some data may have been lost". Fixed with
   `--profile tools down -v`, and added to the runbook.

## Consequences
- \+ Every alert has a runbook entry, and every dashboard number is verified in CI.
- \+ DQ is versioned config with history, and the results are queryable like any other
  table.
- − No Alertmanager or on-call routing locally (alerts show in Prometheus). On AWS:
  Amazon Managed Prometheus + Alertmanager, or CloudWatch alarms.
- − Thresholds are demo-sized; real ones come from SLOs and baselines.
- − The DQ engine is home-grown and covers row-level checks. For profiling, anomaly
  detection on distributions or a UI, adopt Soda/Great Expectations behind the same YAML
  contract.

## Alternatives considered
- **Great Expectations / Soda Core:** richer, but heavier dependencies and config; the
  check types needed here fit in about 150 lines of SQL rendering. The YAML shape is
  close to Soda's, so migrating later would be cheap.
- **Lag from the broker** (Redpanda/Kafka exporters): broker-specific (Redpanda 24.3 does
  not expose consumer-group lag by default) and blind to Flink's own view of its splits.
- **DLQ replay inside Flink** (a second source): it would mix operational replays with
  production traffic and hide them. A separate, explicit tool with a dry run is safer.
