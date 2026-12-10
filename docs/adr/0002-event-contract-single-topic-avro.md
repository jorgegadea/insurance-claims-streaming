# ADR 0002 — Event contract: one topic keyed by policy_id, Avro + Schema Registry

- Status: accepted
- Date: 2026-12-10

## Context
Rules are stateful per policy: a claim must be evaluated against the policy's current
coverage and period, and against previous claims on the same policy. Events must be typed,
evolvable and cheap on the wire. Money must never pass through floating point.

## Decision
- **One topic `insurance.events.raw`, key = `policy_id`.** Policy and claim events for the same
  policy land in the same partition, so Kafka gives per-policy ordering and the Flink job can key
  by `policy_id` without a co-partitioned join of two topics.
- **Schema `InsuranceEvent` v1** (`schemas/insurance_event.v1.avsc`): common envelope
  (`event_id`, `event_type`, `event_time`, `policy_id`) + `payload` as a **union of
  `PolicyPayload | ClaimPayload`**.
- Logical types: `decimal(12,2)` for money, `timestamp-millis` for `event_time`, `date` for
  policy dates, `uuid` for `event_id`.
- **Schema Registry, subject `insurance.events.raw-value`, compatibility BACKWARD.** New
  versions may only add optional fields with defaults. The demo producer auto-registers; in
  production CI registers schemas after a compatibility check and producers don't.
- **Two validation layers:** Avro/Registry guarantees structure; `rules_engine.mapping`
  guarantees semantics (negative amount, payload/event-type mismatch, end < start…) and raises
  `InvalidEventError(reason)` with a stable code that becomes the DLQ reason.
- **Ground truth is out-of-band.** The generator writes fraud/fault labels to a separate file.
  Nothing in the Kafka record says "this is fraud", so the pipeline can't cheat and the labels
  can be used to measure it.

## Consequences
- + Per-policy ordering without joins; one consumer group; simple keyed state.
- + Exact money; compact binary payloads; evolution policed by the Registry.
- − A hot policy means a hot partition (not a real risk: claims per policy are tiny).
- − Union payload means consumers must check the branch matches `event_type`; done in `mapping`.
- − `event_time` precision is milliseconds; the generator emits whole seconds so ground truth
  equals what consumers decode. Found by an Avro round-trip test.
- − `uuid` logical type decodes to `uuid.UUID` in fastavro; consumers normalise to `str`.

## Alternatives considered
- **Two topics (policies, claims)** + Flink `KeyedCoProcessFunction`: cleaner topic semantics,
  but no ordering guarantee across topics, and a join to maintain. Kept as an option if policy
  events start coming from a different system (CDC).
- **JSON + JSON Schema**: readable, but bigger, slower and floats for money unless strings.
- **Protobuf**: equally valid; Avro chosen for its first-class support in Spark/Flink/Glue and
  in the Confluent tooling.
