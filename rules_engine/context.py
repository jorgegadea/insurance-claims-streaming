"""State access for rules.

Rules never own state: they read it through `RuleContext`. This is what lets the same
rule classes run inside a Flink KeyedProcessFunction (backed by ValueState/ListState,
checkpointed) and in unit tests (backed by dicts), with zero Flink imports here.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Sequence
from datetime import datetime
from typing import Protocol

from rules_engine.models import EventType, InsuranceEvent, PolicySnapshot


class RuleContext(Protocol):
    def policy(self, policy_id: str) -> PolicySnapshot | None: ...

    def claim_open_times(self, policy_id: str, since: datetime) -> Sequence[datetime]:
        """Event times of claims opened on this policy at or after `since`."""
        ...


class InMemoryContext:
    """Reference implementation. Mirrors what the Flink operator keeps per policy_id key."""

    def __init__(self) -> None:
        self._policies: dict[str, PolicySnapshot] = {}
        self._claim_opens: dict[str, list[datetime]] = defaultdict(list)

    # --- read side (RuleContext) ---
    def policy(self, policy_id: str) -> PolicySnapshot | None:
        return self._policies.get(policy_id)

    def claim_open_times(self, policy_id: str, since: datetime) -> Sequence[datetime]:
        return [t for t in self._claim_opens.get(policy_id, []) if t >= since]

    # --- write side (called by the operator AFTER evaluation) ---
    def record(self, event: InsuranceEvent) -> None:
        if event.event_type in (EventType.POLICY_CREATED, EventType.POLICY_UPDATED):
            if (
                event.coverage_limit is None
                or event.policy_start is None
                or event.policy_end is None
            ):
                raise ValueError(f"policy event {event.event_id} missing policy fields")
            self._policies[event.policy_id] = PolicySnapshot(
                policy_id=event.policy_id,
                coverage_limit=event.coverage_limit,
                start=event.policy_start,
                end=event.policy_end,
            )
        elif event.event_type is EventType.CLAIM_OPENED:
            self._claim_opens[event.policy_id].append(event.event_time)

    def evict_before(self, cutoff: datetime) -> None:
        """Equivalent to state TTL / timer-based cleanup in Flink. Keeps state bounded."""
        for pid, times in self._claim_opens.items():
            self._claim_opens[pid] = [t for t in times if t >= cutoff]
