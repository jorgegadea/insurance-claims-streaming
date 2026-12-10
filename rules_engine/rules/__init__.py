"""Concrete rules. Each class registers itself so YAML can reference it by name."""

from rules_engine.rules.claim_rules import (
    ClaimExceedsCoverage,
    ClaimOutsidePolicyPeriod,
    EarlyClaim,
    HighClaimFrequency,
    SuspiciousRoundAmount,
)

RULE_CLASSES = {
    cls.__name__: cls
    for cls in (
        ClaimOutsidePolicyPeriod,
        ClaimExceedsCoverage,
        HighClaimFrequency,
        EarlyClaim,
        SuspiciousRoundAmount,
    )
}

__all__ = ["RULE_CLASSES"]
