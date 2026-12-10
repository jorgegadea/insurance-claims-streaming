from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, date, datetime
from decimal import Decimal
from itertools import count

import pytest

from rules_engine import EventType, InMemoryContext, InsuranceEvent

_ids = count(1)


def _ts(day: date) -> datetime:
    return datetime(day.year, day.month, day.day, 12, 0, tzinfo=UTC)


@pytest.fixture
def ctx() -> InMemoryContext:
    c = InMemoryContext()
    c.record(
        InsuranceEvent(
            event_id="p-1",
            event_type=EventType.POLICY_CREATED,
            event_time=_ts(date(2026, 1, 1)),
            policy_id="POL-1",
            coverage_limit=Decimal("10000"),
            policy_start=date(2026, 1, 1),
            policy_end=date(2026, 12, 31),
        )
    )
    return c


@pytest.fixture
def claim() -> Callable[..., InsuranceEvent]:
    def _make(
        day: date = date(2026, 6, 1),
        amount: str = "1234.56",
        policy_id: str = "POL-1",
        event_type: EventType = EventType.CLAIM_OPENED,
    ) -> InsuranceEvent:
        n = next(_ids)
        return InsuranceEvent(
            event_id=f"c-{n}",
            event_type=event_type,
            event_time=_ts(day),
            policy_id=policy_id,
            claim_id=f"CLM-{n}",
            amount=Decimal(amount),
        )

    return _make
