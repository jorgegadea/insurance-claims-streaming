"""Triage and replay the DLQ after the upstream bug is fixed.

    python -m tools.dlq_replay                      # dry run: plan only
    python -m tools.dlq_replay --apply              # re-produce repairable records to raw
    python -m tools.dlq_replay --export /data/dlq   # write review/unrecoverable sets as JSONL

Every DLQ record gets one action:
  repair     bytes are a JSON event from a misconfigured producer: convert to the Avro
             contract, re-validate, re-produce to the raw topic (same key, same event_id)
  retry      unknown schema id: the writer schema may be registered now; re-produce as is
  review     schema-valid but semantically invalid (negative amount, end < start...):
             a person decides; exported, never replayed automatically
  drop       unreadable bytes; exported for the record

Safe to run twice: replayed events keep their event_id, so the Flink dedup (and the Silver
MERGE) absorb a second replay. Replayed records carry their original event time, so they
arrive behind the watermark: they are processed, flagged is_late and copied to the late
topic, which is exactly what a replay is.
"""

from __future__ import annotations

import argparse
import base64
import json
import sys
import time
import uuid
from collections import Counter
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from clients.kafka import KafkaSettings
from clients.registry import RegistrySettings
from clients.wire import WIRE_FORMATS
from rules_engine.mapping import VALIDATION_REASONS, InvalidEventError, event_from_record

ACTIONS = ("repair", "retry", "review", "drop")
_POLICY_DECIMALS = ("coverage_limit", "annual_premium")
_POLICY_DATES = ("start_date", "end_date")
_FOREIGN_HEADER = frozenset(w.reason for w in WIRE_FORMATS.values())  # not our framing


@dataclass
class Plan:
    action: str
    reason: str
    dlq: dict[str, Any]
    record: dict[str, Any] | None = None  # repaired, typed record (action=repair)
    raw: bytes | None = None  # bytes to re-produce as is (action=retry)
    note: str = ""


@dataclass
class Report:
    plans: list[Plan] = field(default_factory=list)

    def counts(self) -> Counter[tuple[str, str]]:
        return Counter((p.action, p.reason) for p in self.plans)


def json_to_record(obj: dict[str, Any]) -> dict[str, Any]:
    """JSON event (as a misconfigured producer wrote it) -> typed record of the Avro contract."""
    try:
        payload = dict(obj["payload"])
        record = {
            "event_id": str(uuid.UUID(str(obj["event_id"]))),
            "event_type": str(obj["event_type"]),
            "event_time": datetime.fromisoformat(str(obj["event_time"])),
            "policy_id": str(obj["policy_id"]),
        }
        if "coverage_limit" in payload:
            for k in _POLICY_DECIMALS:
                payload[k] = Decimal(str(payload[k]))
            for k in _POLICY_DATES:
                payload[k] = date.fromisoformat(str(payload[k]))
        elif payload.get("amount") is not None:
            payload["amount"] = Decimal(str(payload["amount"]))
    except (KeyError, TypeError, ValueError, InvalidOperation) as exc:
        raise ValueError(f"not an event: {type(exc).__name__}: {exc}") from exc
    record["payload"] = payload
    return record


def classify(dlq: dict[str, Any]) -> Plan:
    stage, reason = dlq.get("stage"), str(dlq.get("reason"))
    raw = base64.b64decode(dlq["raw_b64"]) if dlq.get("raw_b64") else None
    if stage == "validate" or reason in VALIDATION_REASONS:
        return Plan("review", reason, dlq, note="semantic error: needs a business decision")
    if reason == "unknown_schema_id" and raw is not None:
        return Plan("retry", reason, dlq, raw=raw, note="schema may be registered now")
    if reason in _FOREIGN_HEADER and raw is not None:
        try:
            obj = json.loads(raw)
            record = json_to_record(obj)
            event_from_record(record)  # same semantic validation as the job
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError, InvalidEventError) as exc:
            return Plan("drop", reason, dlq, note=f"unreadable: {type(exc).__name__}")
        return Plan("repair", reason, dlq, record=record, note="JSON event -> Avro")
    return Plan("drop", reason, dlq, note="no repair strategy")


def plan_all(dlq_records: Iterable[dict[str, Any]]) -> Report:
    return Report([classify(d) for d in dlq_records])


def consume_dlq(kafka: KafkaSettings, topic: str, idle_s: float = 5.0) -> list[dict[str, Any]]:
    from confluent_kafka import Consumer

    c = Consumer(kafka.librdkafka({"group.id": f"dlq-replay-{uuid.uuid4()}",
                  "auto.offset.reset": "earliest", "enable.auto.commit": False,
                  "isolation.level": "read_committed"}))  # fmt: skip
    c.subscribe([topic])
    out, last = [], time.monotonic()
    try:
        while time.monotonic() - last < idle_s:
            msg = c.poll(1.0)
            if msg is not None and msg.error() is None:
                value = msg.value()
                if value is not None:  # skip tombstones
                    out.append(json.loads(value))
                last = time.monotonic()
    finally:
        c.close()
    return out


def apply(report: Report, kafka: KafkaSettings, registry: RegistrySettings, topic: str) -> int:
    from generator.faults import Emission
    from generator.sinks import KafkaSink

    sink = KafkaSink.from_config(topic, kafka, registry, auto_register=False)
    sent = 0
    for p in report.plans:
        key = str(p.dlq.get("key") or "")
        if p.action == "repair" and p.record is not None:
            t = p.record["event_time"]
            sink.send(Emission(0, key or p.record["policy_id"], p.record, None, t))
        elif p.action == "retry" and p.raw is not None:
            sink.send(Emission(0, key, None, p.raw, datetime.now().astimezone()))
        else:
            continue
        sent += 1
    sink.close()
    return sent


def export(report: Report, out_dir: Path) -> dict[str, int]:
    out_dir.mkdir(parents=True, exist_ok=True)
    written: Counter[str] = Counter()
    handles = {a: (out_dir / f"{a}.jsonl").open("w", encoding="utf-8") for a in ("review", "drop")}
    try:
        for p in report.plans:
            if p.action in handles:
                handles[p.action].write(json.dumps(p.dlq | {"triage_note": p.note}) + "\n")
                written[p.action] += 1
    finally:
        for h in handles.values():
            h.close()
    return dict(written)


def main(argv: Sequence[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--bootstrap-servers", default=None, help="default: $KAFKA_BOOTSTRAP")
    ap.add_argument("--schema-registry", default=None, help="default: $SCHEMA_REGISTRY_URL")
    ap.add_argument("--dlq-topic", default="insurance.events.dlq")
    ap.add_argument("--raw-topic", default="insurance.events.raw")
    ap.add_argument("--apply", action="store_true", help="re-produce repair/retry records")
    ap.add_argument("--export", type=Path, default=None, help="dir for review/drop JSONL")
    a = ap.parse_args(argv)
    kafka = KafkaSettings.from_env("redpanda:9092").with_bootstrap(a.bootstrap_servers)
    registry = RegistrySettings.from_env("http://redpanda:8081").with_url(a.schema_registry)

    report = plan_all(consume_dlq(kafka, a.dlq_topic))
    print(f"== DLQ triage: {len(report.plans)} records ==")
    for (action, reason), n in sorted(report.counts().items()):
        print(f"  {action:<7} {reason:<28} {n}")
    if a.export:
        print(f"exported: {export(report, a.export)} -> {a.export}")
    replayable = sum(p.action in ("repair", "retry") for p in report.plans)
    if a.apply:
        print(f"replayed {apply(report, kafka, registry, a.raw_topic)} "
              f"records to {a.raw_topic}")  # fmt: skip
    else:
        print(f"dry run: {replayable} records would be replayed (use --apply)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
