from __future__ import annotations

import base64
import json
from datetime import UTC, datetime

import pytest

from generator.cli import main
from generator.faults import Emission
from generator.sinks import JsonlSink, KafkaSink

T = datetime(2026, 1, 1, tzinfo=UTC)
REC = {"event_id": "e1", "event_type": "claim_opened", "event_time": T, "policy_id": "P1",
       "payload": {"claim_id": "C1", "amount": None, "cause": None}}  # fmt: skip


class FakeProducer:
    def __init__(self, buffer_errors=0, fail=False):
        self.sent, self.buffer_errors, self.fail, self.polls = [], buffer_errors, fail, 0
        self.timestamps = []

    def produce(self, topic, *, key, value, timestamp, on_delivery):
        if self.buffer_errors:
            self.buffer_errors -= 1
            raise BufferError
        self.sent.append((topic, key, value))
        self.timestamps.append(timestamp)
        on_delivery("boom" if self.fail else None, None)

    def poll(self, timeout):
        self.polls += 1
        return 0

    def flush(self, timeout):
        return 0


def test_jsonl_sink(tmp_path):
    path = tmp_path / "out" / "e.jsonl"
    with JsonlSink(path) as sink:
        sink.send(Emission(0, "P1", REC, None, T))
        sink.send(Emission(1, "P1", None, b"\xff\x01", T))
    lines = [json.loads(x) for x in path.read_text().splitlines()]
    assert lines[0]["value"]["event_time"] == "2026-01-01T00:00:00+00:00"
    assert base64.b64decode(lines[1]["raw_b64"]) == b"\xff\x01"


def test_kafka_sink_keys_serializes_and_passes_raw_through():
    prod = FakeProducer(buffer_errors=2)
    sink = KafkaSink("t", prod, lambda rec, topic: b"\x00avro:" + rec["event_id"].encode())
    sink.send(Emission(0, "P1", REC, None, T))
    sink.send(Emission(1, "P2", None, b"\xffjunk", T))
    sink.close()
    assert prod.sent == [("t", b"P1", b"\x00avro:e1"), ("t", b"P2", b"\xffjunk")]
    assert sink.delivered == 2 and prod.polls >= 2  # retried after BufferError
    assert prod.timestamps == [int(T.timestamp() * 1000)] * 2  # Kafka ts = event time


def test_kafka_sink_raises_on_delivery_failure():
    sink = KafkaSink("t", FakeProducer(fail=True), lambda rec, topic: b"x")
    sink.send(Emission(0, "P1", REC, None, T))
    with pytest.raises(RuntimeError):
        sink.close()


def test_cli_end_to_end(tmp_path):
    out, labels = tmp_path / "events.jsonl", tmp_path / "labels.jsonl"
    summary_path = tmp_path / "summary.json"
    summary = main(["--policies", "300", "--seed", "3", "--out", str(out),
                    "--labels-out", str(labels), "--summary-out", str(summary_path)])  # fmt: skip
    assert len(out.read_text().splitlines()) == summary["emissions"]
    rows = [json.loads(x) for x in labels.read_text().splitlines()]
    assert rows and all(r["labels"] or r["expected_rules"] for r in rows)
    # emissions include duplicates: originals = total - duplicates
    assert summary["type:policy_created"] >= 300
    assert summary["fault:duplicate"] > 0
    assert json.loads(summary_path.read_text()) == summary
    assert all(r["policy_id"] for r in rows)
