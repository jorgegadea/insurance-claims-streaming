from __future__ import annotations

import io
from collections import Counter

import pytest
from fastavro import schemaless_reader, schemaless_writer
from fastavro.validation import validate

from generator import GeneratorConfig, ScenarioBuilder
from rules_engine import InMemoryContext, RulesEngine, load_rules
from rules_engine.mapping import event_from_record
from rules_engine.registry import DEFAULT_CONFIG as CONFIG


def test_deterministic_per_seed():
    small = GeneratorConfig(policies=50, seed=1)
    a, b = ScenarioBuilder(small).build(), ScenarioBuilder(small).build()
    assert [e.record for e in a] == [e.record for e in b]
    other = ScenarioBuilder(GeneratorConfig(policies=50, seed=2)).build()
    assert [e.record for e in a] != [e.record for e in other]


def test_sorted_by_event_time(events):
    times = [e.event_time for e in events]
    assert times == sorted(times)


def test_event_ids_unique(events):
    ids = [e.record["event_id"] for e in events]
    assert len(ids) == len(set(ids))


def test_every_record_is_avro_valid_and_round_trips(events, schema):
    for ev in events[:2000]:
        assert validate(ev.record, schema, raise_errors=True)
        buf = io.BytesIO()
        schemaless_writer(buf, schema, ev.record)
        buf.seek(0)
        decoded = schemaless_reader(buf, schema, schema)
        # logicalType uuid decodes to uuid.UUID: consumers must normalise (mapping does str())
        assert decoded | {"event_id": str(decoded["event_id"])} == ev.record
        assert event_from_record(decoded).event_id == ev.record["event_id"]


def test_volume_and_mix(events, cfg):
    types = Counter(e.record["event_type"] for e in events)
    assert types["policy_created"] == cfg.policies
    assert types["claim_opened"] > types["claim_paid"] > 0
    labels = Counter(lbl for e in events for lbl in e.labels)
    for pattern in ("early_claim", "exceeds_coverage", "round_amount", "outside_period",
                    "claim_burst", "unknown_policy"):  # fmt: skip
        assert labels[f"fraud:{pattern}"] > 0, pattern


def test_generator_rules_engine_contract(events):
    """Ground truth vs engine on the clean stream: 100% recall, few false positives.

    False positives are legit traffic that happens to trip a rule (e.g. organic claim
    clusters). They are expected and are what the FLAG decision exists for.
    """
    engine, ctx = RulesEngine(load_rules(CONFIG)), InMemoryContext()
    missed, false_pos, legit = [], 0, 0
    for ev in events:
        domain = event_from_record(ev.record)
        fired = {r.rule_id for r in engine.evaluate(domain, ctx).failed}
        ctx.record(domain)
        if not set(ev.expected_rules) <= fired:
            missed.append((ev.labels, ev.expected_rules, fired))
        if not ev.labels and domain.event_type.is_claim:
            legit += 1
            false_pos += bool(fired)
    assert missed == []
    assert false_pos / legit < 0.01


@pytest.mark.parametrize(
    "kwargs",
    [
        {"policies": 0},
        {"fraud_rate": 1.5},
        {"late_mean_minutes": 0},
        {"horizon_days": 10},
    ],
)
def test_invalid_config(kwargs):
    with pytest.raises(ValueError):
        GeneratorConfig(**kwargs)


def test_naive_start_rejected():
    from datetime import datetime

    with pytest.raises(ValueError):
        GeneratorConfig(start=datetime(2026, 1, 1))
