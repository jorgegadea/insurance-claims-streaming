from __future__ import annotations

from datetime import date, timedelta

import pytest

from rules_engine import EventType, Severity
from rules_engine.base import RuleConfigError
from rules_engine.rules.claim_rules import (
    ClaimExceedsCoverage,
    ClaimOutsidePolicyPeriod,
    EarlyClaim,
    HighClaimFrequency,
    SuspiciousRoundAmount,
)


class TestClaimOutsidePolicyPeriod:
    rule = ClaimOutsidePolicyPeriod("outside", Severity.HIGH)

    def test_passes_inside_period(self, ctx, claim):
        assert self.rule.evaluate(claim(), ctx).passed

    def test_fails_unknown_policy(self, ctx, claim):
        r = self.rule.evaluate(claim(policy_id="NOPE"), ctx)
        assert not r.passed and r.reason == "policy not found"

    @pytest.mark.parametrize("day", [date(2025, 12, 31), date(2027, 1, 1)])
    def test_fails_outside_period(self, ctx, claim, day):
        r = self.rule.evaluate(claim(day=day), ctx)
        assert not r.passed and r.severity is Severity.HIGH

    @pytest.mark.parametrize("day", [date(2026, 1, 1), date(2026, 12, 31)])
    def test_boundaries_are_inclusive(self, ctx, claim, day):
        assert self.rule.evaluate(claim(day=day), ctx).passed

    def test_not_applicable_to_paid(self, claim):
        assert not self.rule.applies(claim(event_type=EventType.CLAIM_PAID))


class TestClaimExceedsCoverage:
    def test_at_limit_passes(self, ctx, claim):
        rule = ClaimExceedsCoverage("cov", Severity.HIGH, params={"tolerance": 1.0})
        assert rule.evaluate(claim(amount="10000"), ctx).passed

    def test_above_limit_fails(self, ctx, claim):
        rule = ClaimExceedsCoverage("cov", Severity.HIGH, params={"tolerance": 1.0})
        r = rule.evaluate(claim(amount="10000.01"), ctx)
        assert not r.passed and r.metadata["threshold"] == "10000.0"

    def test_tolerance_applied(self, ctx, claim):
        rule = ClaimExceedsCoverage("cov", Severity.HIGH, params={"tolerance": 0.8})
        assert not rule.evaluate(claim(amount="8500"), ctx).passed

    def test_unknown_policy_is_not_this_rules_concern(self, ctx, claim):
        rule = ClaimExceedsCoverage("cov", Severity.HIGH, params={"tolerance": 1.0})
        assert rule.evaluate(claim(policy_id="NOPE", amount="999999"), ctx).passed

    @pytest.mark.parametrize("params", [{}, {"tolerance": 0}, {"tolerance": "abc"}])
    def test_bad_config_fails_fast(self, params):
        with pytest.raises(RuleConfigError):
            ClaimExceedsCoverage("cov", Severity.HIGH, params=params)


class TestHighClaimFrequency:
    rule = HighClaimFrequency("freq", Severity.MEDIUM, params={"max_claims": 2, "window_days": 30})

    def _open(self, ctx, claim, day):
        ev = claim(day=day)
        result = self.rule.evaluate(ev, ctx)
        ctx.record(ev)  # operator updates state after evaluation
        return result

    def test_triggers_above_max(self, ctx, claim):
        d0 = date(2026, 3, 1)
        assert self._open(ctx, claim, d0).passed
        assert self._open(ctx, claim, d0 + timedelta(days=5)).passed
        r = self._open(ctx, claim, d0 + timedelta(days=10))
        assert not r.passed and r.metadata["count"] == "3"

    def test_old_claims_fall_out_of_window(self, ctx, claim):
        d0 = date(2026, 3, 1)
        self._open(ctx, claim, d0)
        self._open(ctx, claim, d0 + timedelta(days=1))
        assert self._open(ctx, claim, d0 + timedelta(days=40)).passed

    def test_late_event_does_not_count_future_claims(self, ctx, claim):
        """Out-of-order arrival: a late claim must only see claims up to its event time."""
        self._open(ctx, claim, date(2026, 3, 20))
        self._open(ctx, claim, date(2026, 3, 25))
        assert self._open(ctx, claim, date(2026, 2, 1)).passed

    def test_frequency_is_per_policy(self, ctx, claim):
        for _ in range(3):
            ev = claim(policy_id="POL-OTHER")
            ctx.record(ev)
        assert self.rule.evaluate(claim(), ctx).passed

    def test_eviction_bounds_state(self, ctx, claim):
        from datetime import UTC, datetime

        self._open(ctx, claim, date(2026, 3, 1))
        ctx.evict_before(datetime(2026, 4, 1, tzinfo=UTC))
        assert ctx.claim_open_times("POL-1", datetime(2000, 1, 1, tzinfo=UTC)) == []


class TestEarlyClaim:
    rule = EarlyClaim("early", Severity.MEDIUM, params={"min_days": 15})

    def test_fails_within_min_days(self, ctx, claim):
        r = self.rule.evaluate(claim(day=date(2026, 1, 10)), ctx)
        assert not r.passed and r.metadata["days_since_start"] == "9"

    def test_passes_after_min_days(self, ctx, claim):
        assert self.rule.evaluate(claim(day=date(2026, 1, 16)), ctx).passed

    def test_claim_before_start_is_other_rules_concern(self, ctx, claim):
        assert self.rule.evaluate(claim(day=date(2025, 12, 20)), ctx).passed


class TestSuspiciousRoundAmount:
    rule = SuspiciousRoundAmount(
        "round", Severity.LOW, params={"multiple": 1000, "min_amount": 5000}
    )

    @pytest.mark.parametrize(
        ("amount", "passed"),
        [
            ("5000", False),
            ("5000.00", False),
            ("7000", False),
            ("5000.01", True),
            ("4000", True),
            ("6500", True),
        ],
    )
    def test_round_amounts(self, ctx, claim, amount, passed):
        assert self.rule.evaluate(claim(amount=amount), ctx).passed is passed
