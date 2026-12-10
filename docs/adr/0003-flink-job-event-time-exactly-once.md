# ADR 0003: Flink job, event-time ordering and exactly-once

- Status: accepted
- Date: 2026-12-10

## Context
Stateful fraud rules (ADR 0001) must see each policy's events in **event-time order**, even
though Kafka delivers them out of order (producer retries, late devices, catch-up after a
failure). Duplicates and poison messages are expected (ADR 0002). Alerts feed people and
Silver feeds reporting, so outputs must not be duplicated or lost across failures.

## Decision

**Topology** (`flink_jobs/claims_job.py`; logic in `flink_jobs/core`, pure Python):

```
Kafka raw ──► SQL source (value.format=raw, per-partition watermarks on Kafka timestamp)
          ──► Parse ──side──► DLQ (deserialize | validate, with partition/offset + raw bytes)
          ──► keyBy(event_id)  Dedup        ValueState<bool>, TTL 7 days
          ──► keyBy(policy_id) EvaluateRules PolicyState (snapshot, recent claims, buffer)
                                             + event-time timers
          ──► validated │ side: alerts, late ──► KafkaSink EXACTLY_ONCE (x4)
```

1. **Bytes in, our own decoder.** The SQL Kafka connector with `value.format=raw` hands
   over the raw bytes plus partition/offset metadata. Decoding happens in Python
   (Confluent wire format, writer schema from the Registry, resolved against reader v1),
   so a poison message goes to the DLQ instead of failing the source. A Registry outage
   is transient: the task fails and restarts from checkpoint rather than dropping data.
2. **Dedup before rules**, keyed by `event_id`. The TTL is processing time and only bounds
   state. It has to be longer than the longest resend we accept (replays up to 48 h).
3. **Ordering buffer per policy.** Events wait in keyed state until the watermark passes
   them. Then they are evaluated in `(event_time, policy-before-claim, event_id)` order.
   An event that is already behind the watermark when it arrives is **processed anyway**:
   it updates state, is flagged `is_late`, and a copy goes to the `late` topic for
   reconciliation. Data is never dropped.
4. **Watermarks are generated in the source, per Kafka partition**, from the Kafka record
   timestamp (`WATERMARK FOR kafka_ts AS kafka_ts - 60 min`, idle timeout 30 s).
   Producer contract: record timestamp (CreateTime) = `event_time`.
5. **Exactly-once end to end:** checkpoints every 10 s, Kafka source offsets in the
   checkpoint, `KafkaSink` with `EXACTLY_ONCE` (Kafka transactions committed when a
   checkpoint completes), consumers read with `isolation.level=read_committed`.
   `transaction.timeout.ms` is 10 min, below Redpanda's 15 min maximum.
6. **Outputs are JSON** (flat, money as string). Output topics use `LogAppendTime`, so
   retention runs on wall-clock time and not on event times from a simulated past year.

## Delivery guarantees per hop

| Hop | Guarantee | How |
|---|---|---|
| generator → raw | at-least-once, no broker-level dups | idempotent producer, `acks=all`. App-level resends still happen. |
| raw → Flink state | exactly-once | offsets in checkpoints, replay from the last checkpoint |
| app-level duplicates | removed | dedup on `event_id` (TTL 7 d) |
| Flink → output topics | exactly-once | 2PC Kafka transactions on checkpoint |
| output → Spark/Silver (next phase) | idempotent | `read_committed` + `MERGE` on `event_id` |

## Evidence
- `tests/unit/stream/test_job_simulation.py`: the whole job semantics without a JVM.
- `tests/integration/test_flink_job_local.py`: the real PyFlink pipeline on a mini-cluster.
- `make demo`: 4,842 emissions → 4,734 valid, 0 duplicates leaked, DLQ 24/24 with the
  expected reasons, 90/90 injected fraud alerts. The 30 rejects and 65 flags are
  **identical** to the pure rules engine run on the clean stream.
- `make chaos`: `kill -9` of the TaskManager mid-stream, restore from checkpoint, **same
  output** as the clean run.

## What the end-to-end runs found (kept as regression tests)
1. **`zstd-jni` is not bundled** in `flink-sql-connector-kafka`. The source died with
   `NoClassDefFoundError` on the first zstd batch. A consumer has to support every codec
   its producers use. Fixed by adding the jar to the image.
2. **PyFlink bug:** `WatermarkStrategy.with_idleness()` returns a new strategy that drops
   a Python `TimestampAssigner` set before it. The watermark stayed at `Long.MIN_VALUE`,
   so no timer fired and nothing was emitted. The local test hadn't caught it: it used no
   idleness, and a bounded source emits MAX at the end. Fixed by setting the assigner last.
3. **Watermarks after decoding are not per partition.** The first version assigned them
   after `Parse`. A subtask reading several partitions merges them. In the chaos test,
   catch-up after restore let a partition that was ahead push the watermark: 543 events
   arrived "late" and 1 frequency alert was missed, because a 4th claim was evaluated
   before the 3 earlier ones. Fixed by moving the watermarks into the source (decision 4).
4. **Future-dated records poison per-partition watermarks.** The generator copied
   malformed records with an event_time from months away. That one record moved its
   partition's watermark ahead, and 381 events came out late. Fixed in the generator, with
   a test that no record is future-dated. **In production** this has to be enforced at the
   broker: `log.message.timestamp.after.max.ms` (KIP-937) rejects records too far in the
   future.

## Consequences
- \+ Deterministic stateful rules despite out-of-order delivery and failures.
- \+ Poison messages and late data are visible (DLQ / late topics), never silently dropped.
- − **Latency.** An alert waits for the out-of-orderness bound (event time) plus a
  checkpoint (≤ 10 s) before it is visible to `read_committed` consumers.
- − **Correctness depends on the producer's timestamp contract.** Kafka timestamps drive
  the watermarks, while payload `event_time` drives the rules. Producers that don't set
  the timestamp would get wall-clock watermarks.
- − **Python UDF cost.** Beam-based Python workers add serialization and bundle latency;
  they are fine at this scale. For hot paths, port Parse/Dedup to Java, or keep Python only
  for the rules.
- − **`PolicyState` is one pickled ValueState per policy.** That is cheap for small keys,
  but there is no schema evolution of the state across code changes (use savepoints with
  care). Production would use RocksDB and a TTL/timer on `policy_end`.
- − **Demo artefact.** The generator compresses a year into ~10 s, and the watermark is
  emitted every 200 ms of wall clock (days of event time). So few events land behind the
  watermark in the e2e run. The late path is covered by unit and simulation tests.

## Alternatives considered
- **Flink SQL only:** dedup (`ROW_NUMBER`) and windows are easy; stateful multi-rule logic
  with versioned YAML and an ordering buffer is not, and testing it is harder.
- **Java/Scala job:** faster, with first-class APIs (per-split watermarks from the payload,
  CEP). PyFlink was chosen so the rules engine is shared with Python tests and Spark
  backfills. Revisit if throughput requires it.
- **Spark Structured Streaming for the rules:** micro-batches, and arbitrary stateful
  processing (`applyInPandasWithState`) with weaker event-time timer semantics. Spark stays
  where it shines: writing Delta (next phase).
- **Drop late events** (Flink's default for windows): simpler, but loses data that
  regulators and finance care about.
