from __future__ import annotations

from collections import Counter
from itertools import pairwise

import pytest
from fastavro.validation import validate

from generator import FaultInjector, GeneratorConfig
from rules_engine.mapping import InvalidEventError, event_from_record


@pytest.fixture(scope="module")
def emissions(cfg, events):
    return FaultInjector(cfg).apply(events)


def by_label(emissions, label):
    return [e for e in emissions if label in e.labels]


def test_no_faults_means_identity(events):
    clean = GeneratorConfig(duplicate_rate=0, late_rate=0, malformed_rate=0)
    out = FaultInjector(clean).apply(events)
    assert [e.record for e in out] == [e.record for e in events]
    assert [e.seq for e in out] == list(range(len(events)))


def test_emission_order_and_seq(emissions):
    assert [e.seq for e in emissions] == list(range(len(emissions)))
    assert all(a.emit_time <= b.emit_time for a, b in pairwise(emissions))


def test_rates_roughly_respected(emissions, events, cfg):
    n = len(events)
    assert len(by_label(emissions, "fault:duplicate")) == pytest.approx(
        n * cfg.duplicate_rate, rel=0.25
    )
    assert len(by_label(emissions, "fault:late")) == pytest.approx(n * cfg.late_rate, rel=0.3)
    assert len(by_label(emissions, "fault:malformed")) == pytest.approx(
        n * cfg.malformed_rate, rel=0.3
    )


def test_duplicates_reuse_event_id_and_expect_nothing(emissions):
    originals = Counter(e.event_id for e in emissions if "fault:duplicate" not in e.labels)
    for d in by_label(emissions, "fault:duplicate"):
        assert originals[d.event_id] == 1
        assert d.expected_rules == ()
    assert by_label(emissions, "fault:duplicate:replay")


def test_late_events_arrive_out_of_order(emissions):
    late = by_label(emissions, "fault:late")
    assert all(e.late_by.total_seconds() > 0 for e in late)
    out_of_order = 0
    max_seen = None
    for e in emissions:
        if e.record is None:
            continue
        t = e.record["event_time"]
        if max_seen is not None and t < max_seen:
            out_of_order += 1
        max_seen = t if max_seen is None else max(max_seen, t)
    assert out_of_order > 0
    # exponential tail: some exceed 1h (=> would be "too late" with a 1h watermark delay)
    assert any(e.late_by.total_seconds() > 3600 for e in late)


def test_malformed_never_decodes_as_valid_event(emissions, schema):
    kinds = Counter()
    for e in by_label(emissions, "fault:malformed"):
        kind = e.labels[-1].rsplit(":", 1)[-1]
        kinds[kind] += 1
        if e.raw is not None:
            # Confluent deserializer rejects anything without magic byte 0x00 => DLQ
            assert e.raw[:1] != b"\x00"
        else:
            assert validate(e.record, schema, raise_errors=True)  # structurally valid...
            with pytest.raises(InvalidEventError) as exc:  # ...semantically not
                event_from_record(e.record)
            assert exc.value.reason == kind
    assert set(kinds) == {"corrupt_bytes", "json_payload", "negative_amount",
                          "payload_type_mismatch", "invalid_policy_period"}  # fmt: skip


def test_no_record_is_future_dated(emissions):
    """Kafka timestamp (= event_time) never ahead of emission: one future-dated record would
    push the per-partition watermark forward and make its partition late."""
    for e in emissions:
        assert e.timestamp_ms <= int(e.emit_time.timestamp() * 1000), e.labels
