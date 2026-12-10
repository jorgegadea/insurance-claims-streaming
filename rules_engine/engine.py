"""RulesEngine: evaluates all applicable rules and derives a single routing decision.

A rule that raises is isolated: it produces a CRITICAL failed result instead of crashing
the operator (a crash would mean restart-from-checkpoint and a poison-pill loop).
"""

from __future__ import annotations

import logging
from collections.abc import Sequence

from rules_engine.base import Rule
from rules_engine.context import RuleContext
from rules_engine.models import (
    Decision,
    EvaluationOutcome,
    InsuranceEvent,
    RuleResult,
    Severity,
)

log = logging.getLogger(__name__)


class RulesEngine:
    def __init__(
        self,
        rules: Sequence[Rule],
        reject_at: Severity = Severity.HIGH,
        flag_at: Severity = Severity.LOW,
    ) -> None:
        if flag_at > reject_at:
            raise ValueError("flag_at must be <= reject_at")
        self.rules = tuple(rules)
        self.reject_at = reject_at
        self.flag_at = flag_at

    def evaluate(self, event: InsuranceEvent, ctx: RuleContext) -> EvaluationOutcome:
        results: list[RuleResult] = []
        for rule in self.rules:
            if not rule.applies(event):
                continue
            try:
                results.append(rule.evaluate(event, ctx))
            except Exception as exc:  # isolate faulty rules (logged above, not swallowed)
                log.exception("rule %s failed on event %s", rule.rule_id, event.event_id)
                results.append(
                    RuleResult(
                        rule.rule_id,
                        rule.version,
                        passed=False,
                        severity=Severity.CRITICAL,
                        reason=f"rule error: {type(exc).__name__}",
                    )
                )
        return EvaluationOutcome(event.event_id, self._decide(results), tuple(results))

    def _decide(self, results: Sequence[RuleResult]) -> Decision:
        worst = max((r.severity for r in results if not r.passed), default=None)
        if worst is None or worst < self.flag_at:
            return Decision.ACCEPT
        if worst >= self.reject_at:
            return Decision.REJECT
        return Decision.FLAG
