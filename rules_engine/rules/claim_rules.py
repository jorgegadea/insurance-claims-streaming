from __future__ import annotations

from datetime import timedelta
from decimal import Decimal
from typing import ClassVar

from rules_engine.base import Rule, RuleConfigError
from rules_engine.context import RuleContext
from rules_engine.models import EventType, InsuranceEvent

_CLAIM_OPENED = frozenset({EventType.CLAIM_OPENED})
_CLAIMS_WITH_AMOUNT = frozenset(
    {EventType.CLAIM_OPENED, EventType.CLAIM_UPDATED, EventType.CLAIM_PAID}
)

Violation = tuple[str, dict[str, str]] | None


class ClaimOutsidePolicyPeriod(Rule):
    """Claim on an unknown policy or outside its coverage period.

    Note: "unknown policy" can be a late-arriving policy event, not fraud. The Flink job
    mitigates this by buffering claims for unknown policies up to the allowed lateness
    before evaluating (see ADR on late data).
    """

    applies_to: ClassVar = _CLAIM_OPENED

    def _check(self, event: InsuranceEvent, ctx: RuleContext) -> Violation:
        policy = ctx.policy(event.policy_id)
        if policy is None:
            return "policy not found", {"policy_id": event.policy_id}
        day = event.event_time.date()
        if not policy.is_active_on(day):
            return "claim outside policy period", {
                "claim_date": day.isoformat(),
                "policy_start": policy.start.isoformat(),
                "policy_end": policy.end.isoformat(),
            }
        return None


class ClaimExceedsCoverage(Rule):
    """Claim amount above coverage_limit * tolerance."""

    applies_to: ClassVar = _CLAIMS_WITH_AMOUNT

    def _validate_params(self) -> None:
        self.tolerance: Decimal = self._param("tolerance", Decimal)
        if self.tolerance <= 0:
            raise RuleConfigError(f"{self.rule_id}: tolerance must be > 0")

    def _check(self, event: InsuranceEvent, ctx: RuleContext) -> Violation:
        policy = ctx.policy(event.policy_id)
        if policy is None or event.amount is None:
            return None  # covered by ClaimOutsidePolicyPeriod / schema validation
        threshold = policy.coverage_limit * self.tolerance
        if event.amount > threshold:
            return "amount exceeds coverage", {
                "amount": str(event.amount),
                "threshold": str(threshold),
            }
        return None


class HighClaimFrequency(Rule):
    """Stateful: more than `max_claims` claims opened on the same policy within `window_days`.

    Counts the current event plus prior opens from state. In Flink, prior opens live in
    ListState keyed by policy_id with TTL = window_days (+ allowed lateness).
    """

    applies_to: ClassVar = _CLAIM_OPENED

    def _validate_params(self) -> None:
        self.max_claims: int = self._param("max_claims", int)
        self.window = timedelta(days=self._param("window_days", int))
        if self.max_claims < 1 or self.window <= timedelta(0):
            raise RuleConfigError(f"{self.rule_id}: max_claims >= 1 and window_days > 0")

    def _check(self, event: InsuranceEvent, ctx: RuleContext) -> Violation:
        since = event.event_time - self.window
        prior = [t for t in ctx.claim_open_times(event.policy_id, since) if t <= event.event_time]
        count = len(prior) + 1
        if count > self.max_claims:
            return "too many claims in window", {
                "count": str(count),
                "max_claims": str(self.max_claims),
                "window_days": str(self.window.days),
            }
        return None


class EarlyClaim(Rule):
    """Claim opened within `min_days` of policy start: classic fraud indicator."""

    applies_to: ClassVar = _CLAIM_OPENED

    def _validate_params(self) -> None:
        self.min_days: int = self._param("min_days", int)
        if self.min_days < 0:
            raise RuleConfigError(f"{self.rule_id}: min_days must be >= 0")

    def _check(self, event: InsuranceEvent, ctx: RuleContext) -> Violation:
        policy = ctx.policy(event.policy_id)
        if policy is None:
            return None
        days = (event.event_time.date() - policy.start).days
        if 0 <= days < self.min_days:
            return "claim too soon after policy start", {"days_since_start": str(days)}
        return None


class SuspiciousRoundAmount(Rule):
    """Large amounts that are an exact multiple of `multiple` (e.g. 5000.00)."""

    applies_to: ClassVar = _CLAIMS_WITH_AMOUNT

    def _validate_params(self) -> None:
        self.multiple: Decimal = self._param("multiple", Decimal)
        self.min_amount: Decimal = self._param("min_amount", Decimal)
        if self.multiple <= 0:
            raise RuleConfigError(f"{self.rule_id}: multiple must be > 0")

    def _check(self, event: InsuranceEvent, ctx: RuleContext) -> Violation:
        amount = event.amount
        if amount is None or amount < self.min_amount:
            return None
        if amount % self.multiple == 0:
            return "suspicious round amount", {"amount": str(amount)}
        return None
