"""Runs the real PyFlink pipeline (build_pipeline) on a local mini-cluster.

Kafka is replaced by from_collection of Confluent-Avro bytes, so this exercises every Flink
piece of the job (Python UDF operators, keyed state, TTL, event-time timers, side outputs,
watermarks) without a broker. Needs a JVM and `apache-flink` (Python 3.11):
    uv run --with apache-flink==1.20.1 pytest tests/integration
"""

from __future__ import annotations

import io
import json
import struct
import sys
from collections import Counter, defaultdict

import pytest

pytest.importorskip("pyflink")

from fastavro import parse_schema, schemaless_writer
from pyflink.common import Duration, Row, Types
from pyflink.datastream import StreamExecutionEnvironment

from flink_jobs.claims_job import RAW_ROW_TYPE, build_pipeline, watermark_strategy
from flink_jobs.core.decoder import ConfluentAvroDecoder
from generator import FaultInjector, GeneratorConfig, ScenarioBuilder
from generator.serde import load_schema_str

SCHEMA_STR = load_schema_str()


def _encode(record: dict, schema) -> bytes:
    buf = io.BytesIO()
    schemaless_writer(buf, schema, record)
    return b"\x00" + struct.pack(">I", 1) + buf.getvalue()


@pytest.fixture(scope="module")
def run():
    cfg = GeneratorConfig(policies=400, seed=5, malformed_rate=0.01)
    emissions = FaultInjector(cfg).apply(ScenarioBuilder(cfg).build())
    schema = parse_schema(json.loads(SCHEMA_STR))
    rows = [
        Row(e.key, e.raw if e.raw is not None else _encode(e.record, schema), i % 3, e.seq)
        for i, e in enumerate(emissions)
    ]

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(2)
    env.set_python_executable(sys.executable)  # Python workers use the same venv
    raw = env.from_collection(rows, type_info=RAW_ROW_TYPE)
    reader = SCHEMA_STR
    out = build_pipeline(
        raw,
        lambda: ConfluentAvroDecoder(lambda _id: reader, reader),
        # from_collection has no watermarks: derive them from the payload
        assign_watermarks=watermark_strategy(Duration.of_minutes(60), Duration.of_seconds(30)),
    )

    def tag(name: str):
        return lambda s: f"{name}\t{s}"

    tagged = out.validated.map(tag("validated"), output_type=Types.STRING()).union(
        out.alerts.map(tag("alerts"), output_type=Types.STRING()),
        out.late.map(tag("late"), output_type=Types.STRING()),
        out.dlq.map(tag("dlq"), output_type=Types.STRING()),
    )
    results: dict[str, list[dict]] = defaultdict(list)
    with tagged.execute_and_collect("claims-rules-local-test") as it:
        for line in it:
            kind, payload = line.split("\t", 1)
            results[kind].append(json.loads(payload))
    return emissions, results


def test_valid_events_validated_exactly_once(run):
    emissions, out = run
    faults = Counter(lbl for e in emissions for lbl in e.labels)
    expected = len(emissions) - faults["fault:duplicate"] - faults["fault:malformed"]
    ids = [v["event_id"] for v in out["validated"]]
    assert len(ids) == len(set(ids)) == expected


def test_dlq(run):
    emissions, out = run
    malformed = [e for e in emissions if "fault:malformed" in e.labels]
    assert len(out["dlq"]) == len(malformed) > 0
    assert {d["stage"] for d in out["dlq"]} == {"deserialize", "validate"}
    assert all(d["source"]["offset"] is not None for d in out["dlq"])


def test_alerts_cover_ground_truth(run):
    emissions, out = run
    late_policies = {e.key for e in emissions if "fault:late" in e.labels}
    fired = {a["event_id"]: {f["rule_id"] for f in a["failed_rules"]} for a in out["alerts"]}
    clean = [
        e for e in emissions
        if e.expected_rules and "fault:duplicate" not in e.labels and e.key not in late_policies
    ]  # fmt: skip
    assert clean
    assert [e for e in clean if not set(e.expected_rules) <= fired.get(e.event_id, set())] == []


def test_alerts_are_subset_of_validated(run):
    _, out = run
    validated = {v["event_id"]: v for v in out["validated"]}
    for a in out["alerts"]:
        assert validated[a["event_id"]]["decision"] == a["decision"] != "accept"


def test_watermark_strategy_keeps_python_assigner():
    """Regression: PyFlink's with_idleness() drops a Python assigner set before it."""
    s = watermark_strategy(Duration.of_minutes(60), Duration.of_seconds(30))
    assert s._timestamp_assigner is not None
