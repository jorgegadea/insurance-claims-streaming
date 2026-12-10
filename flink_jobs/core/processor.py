"""Event-time ordering + rules evaluation for one policy key. No Flink imports.

Flow inside the keyed operator (key = policy_id):
- on_event: if the event is ahead of the watermark it is buffered and the caller registers an
  event-time timer at its timestamp. If it is already behind the watermark (late beyond the
  bounded out-of-orderness) it is evaluated immediately against current state, flagged
  is_late, and a copy goes to the late topic for reconciliation. Late data is never dropped.
- on_watermark (timer fired): buffered events with ts <= watermark are evaluated in event-time
  order. This is what makes stateful rules deterministic despite out-of-order arrival
  (e.g. a policy_created that arrives after its first claim).
Trade-off: alert latency = out-of-orderness bound (event time). See ADR 0003.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import timedelta
from enum import StrEnum
from typing import Any

from flink_jobs.core.envelope import Envelope
from flink_jobs.core.serialize import alert_payload, late_payload, validated_payload
from flink_jobs.core.state import PolicyState, StateContext
from rules_engine.engine import RulesEngine
from rules_engine.models import Decision


class Kind(StrEnum):
    VALIDATED = "validated"
    ALERT = "alert"
    LATE = "late"


@dataclass(frozen=True, slots=True)
class Output:
    kind: Kind
    payload: dict[str, Any]


@dataclass(frozen=True, slots=True)
class Result:
    outputs: list[Output] = field(default_factory=list)
    timer_ms: int | None = None  # event-time timer the caller must register


class PolicyProcessor:
    def __init__(self, engine: RulesEngine, claim_retention: timedelta = timedelta(days=60)):
        self.engine = engine
        self.claim_retention = claim_retention

    def on_event(self, state: PolicyState, env: Envelope, watermark_ms: int | None) -> Result:
        if watermark_ms is not None and env.event_time_ms <= watermark_ms:
            outs = self._evaluate(state, env, late=True)
            outs.append(Output(Kind.LATE, late_payload(env, watermark_ms)))
            return Result(outs)
        state.pending.append(env)
        return Result(timer_ms=env.event_time_ms)

    def on_watermark(self, state: PolicyState, watermark_ms: int) -> Result:
        ready = [e for e in state.pending if e.event_time_ms <= watermark_ms]
        if not ready:
            return Result()
        state.pending = [e for e in state.pending if e.event_time_ms > watermark_ms]
        ready.sort(key=lambda e: e.sort_key)
        return Result([o for e in ready for o in self._evaluate(state, e, late=False)])

    def _evaluate(self, state: PolicyState, env: Envelope, late: bool) -> list[Output]:
        outcome = self.engine.evaluate(env.event, StateContext(state))
        state.apply(env.event, self.claim_retention)
        outs = [Output(Kind.VALIDATED, validated_payload(env, outcome, late))]
        if outcome.decision is not Decision.ACCEPT:
            outs.append(Output(Kind.ALERT, alert_payload(env, outcome, late)))
        return outs
