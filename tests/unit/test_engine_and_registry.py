from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import ClassVar

import pytest

from rules_engine import Decision, EventType, RulesEngine, Severity, load_rules
from rules_engine.base import Rule, RuleConfigError
from rules_engine.registry import load_rules_from_dict

CONFIG = Path(__file__).parents[2] / "rules_engine" / "config" / "rules.yaml"


class _Boom(Rule):
    applies_to: ClassVar = frozenset({EventType.CLAIM_OPENED})

    def _check(self, event, ctx):
        raise RuntimeError("bug in rule")


class TestRegistry:
    def test_loads_shipped_config(self):
        rules = load_rules(CONFIG)
        assert {r.rule_id for r in rules} == {
            "claim_outside_policy_period",
            "claim_exceeds_coverage",
            "high_claim_frequency",
            "early_claim",
            "suspicious_round_amount",
        }

    def test_disabled_rules_skipped(self):
        cfg = {
            "version": 1,
            "rules": [
                {
                    "id": "a",
                    "class": "ClaimOutsidePolicyPeriod",
                    "severity": "high",
                    "enabled": False,
                },
            ],
        }
        assert load_rules_from_dict(cfg) == []

    @pytest.mark.parametrize(
        "cfg",
        [
            {"version": 2, "rules": []},
            {"version": 1, "rules": [{"class": "ClaimOutsidePolicyPeriod", "severity": "high"}]},
            {"version": 1, "rules": [{"id": "a", "class": "Nope", "severity": "high"}]},
            {
                "version": 1,
                "rules": [
                    {"id": "a", "class": "ClaimOutsidePolicyPeriod", "severity": "x"},
                ],
            },
            {
                "version": 1,
                "rules": [
                    {"id": "a", "class": "ClaimOutsidePolicyPeriod", "severity": "high"},
                    {
                        "id": "a",
                        "class": "EarlyClaim",
                        "severity": "low",
                        "params": {"min_days": 1},
                    },
                ],
            },
        ],
    )
    def test_invalid_config_fails_fast(self, cfg):
        with pytest.raises(RuleConfigError):
            load_rules_from_dict(cfg)


class TestEngine:
    @pytest.fixture
    def engine(self):
        return RulesEngine(load_rules(CONFIG))

    def test_clean_claim_accepted(self, engine, ctx, claim):
        out = engine.evaluate(claim(amount="1234.56"), ctx)
        assert out.decision is Decision.ACCEPT and not out.failed

    def test_low_severity_flags(self, engine, ctx, claim):
        out = engine.evaluate(claim(amount="6000"), ctx)
        assert out.decision is Decision.FLAG
        assert [r.rule_id for r in out.failed] == ["suspicious_round_amount"]

    def test_high_severity_rejects(self, engine, ctx, claim):
        out = engine.evaluate(claim(amount="20000"), ctx)
        assert out.decision is Decision.REJECT

    def test_multiple_failures_worst_wins(self, engine, ctx, claim):
        out = engine.evaluate(claim(day=date(2026, 1, 5), amount="20000"), ctx)
        assert {r.rule_id for r in out.failed} == {
            "claim_exceeds_coverage",
            "early_claim",
            "suspicious_round_amount",
        }
        assert out.decision is Decision.REJECT

    def test_policy_events_skip_claim_rules(self, engine, ctx, claim):
        out = engine.evaluate(claim(event_type=EventType.POLICY_UPDATED), ctx)
        assert out.results == () and out.decision is Decision.ACCEPT

    def test_faulty_rule_is_isolated(self, ctx, claim):
        engine = RulesEngine([_Boom("boom", Severity.LOW)])
        out = engine.evaluate(claim(), ctx)
        assert out.decision is Decision.REJECT
        assert out.failed[0].severity is Severity.CRITICAL

    def test_invalid_thresholds(self):
        with pytest.raises(ValueError):
            RulesEngine([], reject_at=Severity.LOW, flag_at=Severity.HIGH)
