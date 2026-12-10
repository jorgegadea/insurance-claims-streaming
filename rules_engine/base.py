"""Rule abstraction (Template Method + Strategy).

`Rule.evaluate` is the template: it handles applicability and result construction;
subclasses implement `_check` (the strategy) and declare which event types they apply to.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Mapping
from decimal import Decimal, InvalidOperation
from typing import Any, ClassVar

from rules_engine.context import RuleContext
from rules_engine.models import EventType, InsuranceEvent, RuleResult, Severity


class RuleConfigError(ValueError):
    pass


class Rule(ABC):
    applies_to: ClassVar[frozenset[EventType]]

    def __init__(
        self,
        rule_id: str,
        severity: Severity,
        version: int = 1,
        params: Mapping[str, Any] | None = None,
    ) -> None:
        self.rule_id = rule_id
        self.severity = severity
        self.version = version
        self.params: Mapping[str, Any] = params or {}
        self._validate_params()

    def applies(self, event: InsuranceEvent) -> bool:
        return event.event_type in self.applies_to

    def evaluate(self, event: InsuranceEvent, ctx: RuleContext) -> RuleResult:
        violation = self._check(event, ctx)
        if violation is None:
            return RuleResult(self.rule_id, self.version, passed=True, severity=Severity.INFO)
        reason, metadata = violation
        return RuleResult(
            self.rule_id,
            self.version,
            passed=False,
            severity=self.severity,
            reason=reason,
            metadata=metadata,
        )

    @abstractmethod
    def _check(self, event: InsuranceEvent, ctx: RuleContext) -> tuple[str, dict[str, str]] | None:
        """Return None if the event passes, or (reason, metadata) if it violates the rule."""

    def _validate_params(self) -> None:  # noqa: B027 - optional hook
        """Override to fail fast on bad YAML config (at job start, not mid-stream)."""

    def _param(self, name: str, typ: type) -> Any:
        if name not in self.params:
            raise RuleConfigError(f"{self.rule_id}: missing param '{name}'")
        raw = self.params[name]
        try:
            # Decimal via str: Decimal(0.8) from a YAML float would be 0.80000000000000004...
            return Decimal(str(raw)) if typ is Decimal else typ(raw)
        except (TypeError, ValueError, InvalidOperation) as exc:
            raise RuleConfigError(f"{self.rule_id}: invalid param '{name}': {exc}") from exc

    def __repr__(self) -> str:
        return f"{type(self).__name__}(id={self.rule_id!r}, v{self.version}, {self.severity.name})"
