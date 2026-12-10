# ADR 0001 — Rules engine as a pure-Python package, decoupled from Flink

- Status: accepted
- Date: 2026-12-10

## Context
Fraud/validation rules change more often than the pipeline. They need to be unit-tested fast
(no JVM, no cluster), versioned, and traceable in every output record. Some rules are stateful
(e.g. "more than N claims per policy in X days").

## Decision
- `rules_engine/` has **no Flink or Spark imports**. Rules are classes (ABC `Rule`, Template
  Method `evaluate` + Strategy `_check`) declared in versioned YAML.
- Rules **read** state through a `RuleContext` protocol; they never mutate it. The Flink
  `KeyedProcessFunction` (keyed by `policy_id`) implements the context over `ValueState`
  (policy snapshot) and `ListState` (claim open times, TTL = window + allowed lateness), and
  updates state **after** evaluation. Tests use `InMemoryContext`.
- The engine isolates a rule that raises (→ CRITICAL result, event rejected) instead of failing
  the task, to avoid restart-from-checkpoint poison-pill loops.
- Every `RuleResult` carries `rule_id` + `rule_version` downstream (alerts topic, Silver).

## Consequences
- + Sub-second unit tests, ~100% coverage on business logic, reusable from Spark batch backfills.
- + Rules change via YAML + version bump; config errors fail at job startup, not mid-stream.
- − Python UDF overhead in PyFlink (Beam-style process boundary). Acceptable at portfolio scale;
  at high throughput the alternative is porting hot rules to Java/Flink SQL or CEP.
- − Out-of-order events: frequency rule only counts claims with event_time ≤ current event.
  A late claim does not retroactively re-evaluate earlier ones (documented limitation).

## Alternatives considered
- Rules in Flink SQL: declarative but hard to unit-test and to express multi-step logic.
- Drools / external rules service: extra infra and network hop per event; overkill here.
