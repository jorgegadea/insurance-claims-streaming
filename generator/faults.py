"""Transport faults: turn a clean event-time stream into what Kafka actually receives.

- duplicates: same event_id re-sent (producer retry after timeout, or a replay hours later).
  The idempotent producer does NOT remove these: they are app-level resends, so Flink must
  dedup on event_id.
- late events: delivered `late_by` after their event time, i.e. out of order w.r.t. events of
  the same key. Exponential lateness: most fit the allowed lateness, a tail does not.
- malformed: bytes that are not Confluent-Avro (corrupt / JSON from a misconfigured producer)
  and schema-valid but semantically invalid records. Both must end in the DLQ.
"""

from __future__ import annotations

import copy
import json
import random
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from generator.config import GeneratorConfig
from generator.scenario import LabeledEvent
from generator.serde import json_default

MALFORMED_KINDS = (
    "corrupt_bytes",
    "json_payload",
    "negative_amount",
    "payload_type_mismatch",
    "invalid_policy_period",
)


@dataclass(frozen=True, slots=True)
class Emission:
    seq: int
    key: str
    record: dict[str, Any] | None  # Avro-shaped record, or None when `raw` is set
    raw: bytes | None  # pre-encoded (malformed) value, bypasses the Avro serializer
    emit_time: datetime  # simulated processing time
    labels: tuple[str, ...] = ()
    expected_rules: tuple[str, ...] = ()
    late_by: timedelta = timedelta(0)

    @property
    def event_id(self) -> str | None:
        return None if self.record is None else str(self.record["event_id"])

    @property
    def timestamp_ms(self) -> int:
        """Kafka record timestamp (CreateTime). Contract: equals the business event_time, so the
        Flink source can build per-partition watermarks without decoding the payload."""
        t: datetime = self.record["event_time"] if self.record is not None else self.emit_time
        return int(t.timestamp() * 1000)


@dataclass(frozen=True, slots=True)
class _Pending:
    emit_time: datetime
    order: int
    key: str
    record: dict[str, Any] | None
    raw: bytes | None
    labels: tuple[str, ...]
    expected: tuple[str, ...]
    late_by: timedelta


class FaultInjector:
    def __init__(self, cfg: GeneratorConfig, rng: random.Random | None = None) -> None:
        self.cfg = cfg
        self.rng = rng or random.Random(cfg.seed + 1)

    def apply(self, events: Sequence[LabeledEvent]) -> list[Emission]:
        pending: list[_Pending] = []

        def push(
            t: datetime,
            key: str,
            record: dict[str, Any] | None,
            raw: bytes | None,
            labels: tuple[str, ...],
            expected: tuple[str, ...] = (),
            late_by: timedelta = timedelta(0),
        ) -> None:
            pending.append(_Pending(t, len(pending), key, record, raw, labels, expected, late_by))

        for ev in events:
            key = str(ev.record["policy_id"])
            emit, late_by, labels = ev.event_time, timedelta(0), ev.labels
            if self.rng.random() < self.cfg.late_rate:
                minutes = self.rng.expovariate(1 / self.cfg.late_mean_minutes)
                late_by = timedelta(seconds=max(1, round(minutes * 60)))
                emit, labels = emit + late_by, (*labels, "fault:late")
            push(emit, key, ev.record, None, labels, ev.expected_rules, late_by)

            if self.rng.random() < self.cfg.duplicate_rate:
                replay = self.rng.random() < 0.1
                delay = timedelta(
                    hours=self.rng.uniform(1, 48) if replay else 0,
                    seconds=0 if replay else self.rng.uniform(1, 120),
                )
                kind = "fault:duplicate:replay" if replay else "fault:duplicate:retry"
                push(emit + delay, key, copy.deepcopy(ev.record), None, ("fault:duplicate", kind))

        if events:
            for _ in range(round(len(events) * self.cfg.malformed_rate)):
                self._push_malformed(events, push)

        pending.sort(key=lambda p: (p.emit_time, p.order))
        return [
            Emission(seq, p.key, p.record, p.raw, p.emit_time, p.labels, p.expected, p.late_by)
            for seq, p in enumerate(pending)
        ]

    def _push_malformed(self, events: Sequence[LabeledEvent], push: Any) -> None:
        kind = self.rng.choice(MALFORMED_KINDS)
        base = self.rng.choice(events)
        rec = copy.deepcopy(base.record)
        key = str(rec["policy_id"])
        t = base.event_time + timedelta(seconds=self.rng.randint(0, 3600))
        labels = ("fault:malformed", f"fault:malformed:{kind}")
        rec["event_id"] = str(uuid.UUID(int=self.rng.getrandbits(128), version=4))

        if kind == "corrupt_bytes":
            noise = bytes(self.rng.getrandbits(8) for _ in range(self.rng.randint(8, 64)))
            push(t, key, None, b"\xff" + noise, labels)  # magic byte != 0x00
            return
        if kind == "json_payload":
            push(t, key, None, json.dumps(rec, default=json_default).encode(), labels)
            return

        policies = [e for e in events if "coverage_limit" in e.record["payload"]]
        claims = [e for e in events if e.record["payload"].get("amount") is not None]
        if kind == "negative_amount" and claims:
            rec = copy.deepcopy(self.rng.choice(claims).record)
            rec["payload"]["amount"] = -rec["payload"]["amount"]
        elif kind == "payload_type_mismatch" and policies:
            rec["event_type"] = "claim_opened"
            rec["payload"] = copy.deepcopy(self.rng.choice(policies).record["payload"])
        elif kind == "invalid_policy_period" and policies:
            rec = copy.deepcopy(self.rng.choice(policies).record)
            p = rec["payload"]
            p["start_date"], p["end_date"] = p["end_date"], p["start_date"]
            rec["event_type"] = "policy_updated"
        else:
            return
        rec["event_id"] = str(uuid.UUID(int=self.rng.getrandbits(128), version=4))
        # A bad record produced *now*: its event_time (= Kafka timestamp) must be close to the
        # emission time. A copy keeping a random date from elsewhere in the year is a
        # future-dated record, which advances the per-partition watermark and makes the rest
        # of that partition "late" (found by the e2e run, see ADR 0003).
        rec["event_time"] = t
        push(t, str(rec["policy_id"]), rec, None, labels)
