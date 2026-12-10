"""Whole job semantics without a JVM: generator emissions (with faults) -> Confluent Avro bytes
-> parse/DLQ -> dedup -> per-key watermark ordering -> rules. Checked against ground truth.

Watermarks are simulated like Flink's periodic generator: max event time seen minus the
out-of-orderness bound, refreshed every N records, then MAX at end of input.
"""

from __future__ import annotations

from collections import Counter, defaultdict

import pytest

from flink_jobs.core.decoder import DecodeError
from flink_jobs.core.envelope import SourcePosition, parse
from flink_jobs.core.processor import Kind, PolicyProcessor
from flink_jobs.core.state import PolicyState
from generator import FaultInjector, GeneratorConfig, ScenarioBuilder
from rules_engine import RulesEngine, load_rules
from rules_engine.mapping import InvalidEventError
from rules_engine.registry import DEFAULT_CONFIG

from .conftest import encode

BOUND_MS = 3_600_000
WATERMARK_EVERY = 50

DLQ_REASON = {
    "corrupt_bytes": "not_confluent_avro",
    "json_payload": "not_confluent_avro",
    "negative_amount": "negative_amount",
    "payload_type_mismatch": "payload_type_mismatch",
    "invalid_policy_period": "invalid_policy_period",
}


@pytest.fixture(scope="module")
def run():
    from flink_jobs.core.decoder import ConfluentAvroDecoder
    from generator.serde import load_schema_str

    cfg = GeneratorConfig(policies=1500, seed=11)
    emissions = FaultInjector(cfg).apply(ScenarioBuilder(cfg).build())
    decoder = ConfluentAvroDecoder(lambda _id: load_schema_str(), load_schema_str())
    proc = PolicyProcessor(RulesEngine(load_rules(DEFAULT_CONFIG)))

    states: dict[str, PolicyState] = defaultdict(PolicyState)
    timers: dict[str, set[int]] = defaultdict(set)
    seen: set[str] = set()
    out: dict[Kind | str, list[dict]] = defaultdict(list)
    max_ts, watermark = None, None

    def fire(wm: int) -> None:
        for key, ts_set in timers.items():
            for t in sorted(x for x in ts_set if x <= wm):
                ts_set.discard(t)
                for o in proc.on_watermark(states[key], t).outputs:
                    out[o.kind].append(o.payload)

    for i, e in enumerate(emissions):
        raw = e.raw if e.raw is not None else encode(e.record)
        try:
            env = parse(raw, decoder, SourcePosition(e.key, 0, e.seq))
        except (DecodeError, InvalidEventError) as exc:
            out["dlq"].append({"reason": exc.reason, "labels": e.labels})
            continue
        if env.event.event_id in seen:
            out["dup"].append({})
            continue
        seen.add(env.event.event_id)
        max_ts = env.event_time_ms if max_ts is None else max(max_ts, env.event_time_ms)
        r = proc.on_event(states[env.event.policy_id], env, watermark)
        for o in r.outputs:
            out[o.kind].append(o.payload)
        if r.timer_ms is not None:
            timers[env.event.policy_id].add(r.timer_ms)
        if i % WATERMARK_EVERY == 0:
            watermark = max_ts - BOUND_MS
            fire(watermark)
    fire(2**62)  # end of input => MAX watermark
    return emissions, out


def test_every_valid_event_validated_exactly_once(run):
    emissions, out = run
    faults = Counter(lbl for e in emissions for lbl in e.labels)
    expected = len(emissions) - faults["fault:duplicate"] - faults["fault:malformed"]
    ids = [v["event_id"] for v in out[Kind.VALIDATED]]
    assert len(ids) == len(set(ids)) == expected
    assert len(out["dup"]) == faults["fault:duplicate"]


def test_malformed_go_to_dlq_with_expected_reason(run):
    _, out = run
    for d in out["dlq"]:
        kind = d["labels"][-1].rsplit(":", 1)[-1]
        assert d["reason"] == DLQ_REASON[kind]
    assert out["dlq"]


def test_fraud_recall_against_ground_truth(run):
    """Policies touched by beyond-bound late events may legitimately differ (documented)."""
    emissions, out = run
    late_policies = {e.key for e in emissions if "fault:late" in e.labels}
    fired = {a["event_id"]: {f["rule_id"] for f in a["failed_rules"]} for a in out[Kind.ALERT]}
    expected = [e for e in emissions if e.expected_rules and "fault:duplicate" not in e.labels]
    clean = [e for e in expected if e.key not in late_policies]
    missed = [e for e in clean if not set(e.expected_rules) <= fired.get(e.event_id, set())]
    assert clean and missed == []


def test_late_events_flagged_not_dropped(run):
    _, out = run
    late_ids = {p["event_id"] for p in out[Kind.LATE]}
    flagged = {v["event_id"] for v in out[Kind.VALIDATED] if v["is_late"]}
    assert late_ids == flagged
