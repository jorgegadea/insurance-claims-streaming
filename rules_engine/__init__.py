"""Pure-Python rules engine for insurance events. No Flink/Spark dependencies."""

from rules_engine.context import InMemoryContext, RuleContext
from rules_engine.engine import RulesEngine
from rules_engine.models import (
    Decision,
    EvaluationOutcome,
    EventType,
    InsuranceEvent,
    PolicySnapshot,
    RuleResult,
    Severity,
)
from rules_engine.registry import load_rules

__all__ = [
    "Decision",
    "EvaluationOutcome",
    "EventType",
    "InMemoryContext",
    "InsuranceEvent",
    "PolicySnapshot",
    "RuleContext",
    "RuleResult",
    "RulesEngine",
    "Severity",
    "load_rules",
]
