"""Domain model consumed by the rules engine.

The engine assumes events are already schema-valid (Avro + Schema Registry upstream).
Malformed payloads never reach this layer: they go to the DLQ in the Flink job.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from enum import IntEnum, StrEnum


class EventType(StrEnum):
    POLICY_CREATED = "policy_created"
    POLICY_UPDATED = "policy_updated"
    CLAIM_OPENED = "claim_opened"
    CLAIM_UPDATED = "claim_updated"
    CLAIM_PAID = "claim_paid"
    CLAIM_REJECTED = "claim_rejected"

    @property
    def is_claim(self) -> bool:
        return self.value.startswith("claim_")


class Severity(IntEnum):
    """Ordered so that max() over results gives the overall decision."""

    INFO = 0
    LOW = 1
    MEDIUM = 2
    HIGH = 3
    CRITICAL = 4


class Decision(StrEnum):
    """Every valid event goes to the validated topic with its decision (nothing is lost).
    FLAG and REJECT also raise an alert. Gold decides what to do with rejected claims."""

    ACCEPT = "accept"
    FLAG = "flag"  # + alert for human review
    REJECT = "reject"  # + alert, high severity


@dataclass(frozen=True, slots=True)
class InsuranceEvent:
    event_id: str  # idempotency key end-to-end
    event_type: EventType
    event_time: datetime  # event time (watermarks are built on this)
    policy_id: str
    claim_id: str | None = None
    amount: Decimal | None = None  # claim amount (claims only)
    coverage_limit: Decimal | None = None  # policy events only
    policy_start: date | None = None  # policy events only
    policy_end: date | None = None  # policy events only


@dataclass(frozen=True, slots=True)
class PolicySnapshot:
    """Latest known state of a policy. In Flink this lives in keyed ValueState."""

    policy_id: str
    coverage_limit: Decimal
    start: date
    end: date

    def is_active_on(self, day: date) -> bool:
        return self.start <= day <= self.end


@dataclass(frozen=True, slots=True)
class RuleResult:
    rule_id: str
    rule_version: int
    passed: bool
    severity: Severity
    reason: str = ""
    metadata: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class EvaluationOutcome:
    event_id: str
    decision: Decision
    results: tuple[RuleResult, ...]

    @property
    def failed(self) -> tuple[RuleResult, ...]:
        return tuple(r for r in self.results if not r.passed)
