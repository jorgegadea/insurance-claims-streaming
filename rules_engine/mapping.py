"""Map a decoded event record (schema insurance_event.v1) to the domain model.

Avro guarantees *structure*; this layer guarantees *semantics*. Anything that fails here is
schema-valid but business-invalid and goes to the DLQ with `reason` as a stable code.
No Avro library is imported: input is the plain dict any Avro decoder produces.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from rules_engine.models import EventType, InsuranceEvent

_AMOUNT_REQUIRED = frozenset({EventType.CLAIM_OPENED, EventType.CLAIM_PAID})

# Stable DLQ reason codes (stage=validate). Metrics pre-register one counter per code.
VALIDATION_REASONS = (
    "missing_or_invalid_field",
    "naive_event_time",
    "payload_type_mismatch",
    "missing_amount",
    "negative_amount",
    "invalid_policy_period",
    "non_positive_coverage",
)


class InvalidEventError(ValueError):
    """Semantic validation failure. `reason` is a stable code used in the DLQ."""

    def __init__(self, reason: str, event_id: str | None = None, detail: str = "") -> None:
        self.reason = reason
        self.event_id = event_id
        super().__init__(f"{reason} (event_id={event_id}){': ' + detail if detail else ''}")


def event_from_record(record: Mapping[str, Any]) -> InsuranceEvent:
    event_id = record.get("event_id")
    try:
        event_type = EventType(record["event_type"])
        event_time = record["event_time"]
        policy_id = record["policy_id"]
        payload = record["payload"]
    except (KeyError, ValueError) as exc:
        raise InvalidEventError("missing_or_invalid_field", event_id, str(exc)) from exc

    if not isinstance(event_time, datetime) or event_time.tzinfo is None:
        raise InvalidEventError("naive_event_time", event_id)
    if not isinstance(payload, Mapping):
        raise InvalidEventError("payload_type_mismatch", event_id)

    if event_type.is_claim:
        return _claim(event_id, event_type, event_time, policy_id, payload)
    return _policy(event_id, event_type, event_time, policy_id, payload)


def _claim(
    event_id: Any, et: EventType, ts: datetime, policy_id: str, p: Mapping[str, Any]
) -> InsuranceEvent:
    if "claim_id" not in p:
        raise InvalidEventError("payload_type_mismatch", event_id, f"{et} without claim payload")
    amount: Decimal | None = p.get("amount")
    if amount is None and et in _AMOUNT_REQUIRED:
        raise InvalidEventError("missing_amount", event_id)
    if amount is not None and amount < 0:
        raise InvalidEventError("negative_amount", event_id, str(amount))
    return InsuranceEvent(
        event_id=str(event_id),
        event_type=et,
        event_time=ts,
        policy_id=policy_id,
        claim_id=p["claim_id"],
        amount=amount,
    )


def _policy(
    event_id: Any, et: EventType, ts: datetime, policy_id: str, p: Mapping[str, Any]
) -> InsuranceEvent:
    if "coverage_limit" not in p:
        raise InvalidEventError("payload_type_mismatch", event_id, f"{et} without policy payload")
    start: date = p["start_date"]
    end: date = p["end_date"]
    coverage: Decimal = p["coverage_limit"]
    if end < start:
        raise InvalidEventError("invalid_policy_period", event_id, f"{start} > {end}")
    if coverage <= 0:
        raise InvalidEventError("non_positive_coverage", event_id, str(coverage))
    return InsuranceEvent(
        event_id=str(event_id),
        event_type=et,
        event_time=ts,
        policy_id=policy_id,
        coverage_limit=coverage,
        policy_start=start,
        policy_end=end,
    )
