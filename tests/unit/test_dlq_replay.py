from __future__ import annotations

import base64
import json
from collections import Counter

import pytest

from flink_jobs.core.decoder import ConfluentAvroDecoder, DecodeError
from flink_jobs.core.envelope import SourcePosition
from flink_jobs.core.serialize import dlq_payload
from generator import FaultInjector, GeneratorConfig, ScenarioBuilder
from generator.serde import load_schema_str
from rules_engine.mapping import InvalidEventError, event_from_record
from tools.dlq_replay import classify, export, json_to_record, plan_all

EXPECTED_ACTION = {
    "json_payload": "repair",
    "corrupt_bytes": "drop",
    "negative_amount": "review",
    "payload_type_mismatch": "review",
    "invalid_policy_period": "review",
}


@pytest.fixture(scope="module")
def dlq_and_labels():
    """Run the generator's malformed records through the job's own parse step -> DLQ payloads."""
    cfg = GeneratorConfig(policies=2000, seed=21, malformed_rate=0.02)
    emissions = FaultInjector(cfg).apply(ScenarioBuilder(cfg).build())
    decoder = ConfluentAvroDecoder(lambda _id: load_schema_str(), load_schema_str())
    out = []
    for e in emissions:
        if "fault:malformed" not in e.labels:
            continue
        src = SourcePosition(e.key, 0, e.seq)
        if e.raw is not None:
            with pytest.raises(DecodeError) as exc:
                decoder.decode(e.raw)
            dlq = dlq_payload(e.raw, src, "deserialize", exc.value.reason, exc.value.detail)
        else:
            with pytest.raises(InvalidEventError) as exc2:
                event_from_record(e.record)
            dlq = dlq_payload(b"avro-bytes", src, "validate", exc2.value.reason, "", e.event_id)
        out.append((json.loads(json.dumps(dlq)), e.labels[-1].rsplit(":", 1)[-1]))
    return out


def test_every_malformed_kind_gets_the_right_action(dlq_and_labels):
    for dlq, kind in dlq_and_labels:
        assert classify(dlq).action == EXPECTED_ACTION[kind], (kind, dlq["reason"])
    assert {k for _, k in dlq_and_labels} == set(EXPECTED_ACTION)


def test_repaired_records_are_valid_contract_events(dlq_and_labels):
    from fastavro import parse_schema
    from fastavro.validation import validate

    schema = parse_schema(json.loads(load_schema_str()))
    repaired = [classify(d) for d, k in dlq_and_labels if k == "json_payload"]
    assert repaired
    for plan in repaired:
        assert validate(plan.record, schema, raise_errors=True)
        assert event_from_record(plan.record).event_id == plan.record["event_id"]


def test_retry_unknown_schema_keeps_bytes():
    raw = b"\x00\x00\x00\x00\x63abc"
    dlq = dlq_payload(raw, SourcePosition("P1", 0, 1), "deserialize", "unknown_schema_id", "99")
    plan = classify(json.loads(json.dumps(dlq)))
    assert plan.action == "retry" and plan.raw == raw


def test_json_that_is_not_an_event_is_dropped():
    raw = json.dumps({"hello": "world"}).encode()
    dlq = dlq_payload(raw, SourcePosition("P1", 0, 1), "deserialize", "not_confluent_avro", "")
    assert classify(json.loads(json.dumps(dlq))).action == "drop"


def test_json_to_record_rejects_garbage():
    with pytest.raises(ValueError):
        json_to_record({"event_id": "not-a-uuid", "payload": {}})


def test_export_writes_review_and_drop(tmp_path, dlq_and_labels):
    report = plan_all(d for d, _ in dlq_and_labels)
    written = export(report, tmp_path)
    counts = Counter(p.action for p in report.plans)
    assert written == {"review": counts["review"], "drop": counts["drop"]}
    first = json.loads((tmp_path / "review.jsonl").read_text().splitlines()[0])
    assert first["triage_note"] and base64.b64decode(first["raw_b64"])


def test_glue_framing_errors_are_triaged_like_confluent_ones():
    """Same misconfigured-producer bytes, either deployment: same action."""
    raw = json.dumps({"event_id": "x"}).encode()
    pos = SourcePosition("P1", 0, 1)
    plans = [
        classify(dlq_payload(raw, pos, "deserialize", reason, ""))
        for reason in ("not_confluent_avro", "not_glue_avro")
    ]
    assert plans[0].action == plans[1].action
    assert plans[0].note == plans[1].note
