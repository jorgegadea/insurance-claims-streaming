"""Per-policy keyed state and the RuleContext view over it.

In Flink the whole `PolicyState` lives in one ValueState of the operator keyed by policy_id
(a handful of events per key, so one pickled value is cheaper than MapState round-trips from
Python). It holds: latest policy snapshot, recent claim-open times, and events buffered until
the watermark passes them.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from flink_jobs.core.envelope import Envelope
from rules_engine.models import EventType, InsuranceEvent, PolicySnapshot

_POLICY_EVENTS = frozenset({EventType.POLICY_CREATED, EventType.POLICY_UPDATED})


@dataclass(slots=True)
class PolicyState:
    policy: PolicySnapshot | None = None
    claim_opens: list[datetime] = field(default_factory=list)
    pending: list[Envelope] = field(default_factory=list)

    def apply(self, event: InsuranceEvent, claim_retention: timedelta) -> None:
        """Update state AFTER the event has been evaluated (same contract as InMemoryContext)."""
        if event.event_type in _POLICY_EVENTS:
            assert event.coverage_limit is not None
            assert event.policy_start is not None and event.policy_end is not None
            self.policy = PolicySnapshot(
                event.policy_id, event.coverage_limit, event.policy_start, event.policy_end
            )
        elif event.event_type is EventType.CLAIM_OPENED:
            self.claim_opens.append(event.event_time)
            # bounded state: keep only what the widest frequency window can still need
            horizon = max(self.claim_opens) - claim_retention
            self.claim_opens = [t for t in self.claim_opens if t >= horizon]


class StateContext:
    """RuleContext backed by the state of the current key only."""

    def __init__(self, state: PolicyState) -> None:
        self._s = state

    def policy(self, policy_id: str) -> PolicySnapshot | None:
        p = self._s.policy
        return p if p is not None and p.policy_id == policy_id else None

    def claim_open_times(self, policy_id: str, since: datetime) -> Sequence[datetime]:
        return [t for t in self._s.claim_opens if t >= since]
