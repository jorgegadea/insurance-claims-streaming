from __future__ import annotations

from dataclasses import dataclass, fields
from datetime import UTC, datetime


@dataclass(frozen=True, slots=True)
class GeneratorConfig:
    """All knobs of the synthetic stream. Same config + seed => byte-identical output."""

    policies: int = 500
    seed: int = 42
    start: datetime = datetime(2026, 1, 1, tzinfo=UTC)
    horizon_days: int = 365

    # business behaviour
    update_rate: float = 0.2  # share of policies with a coverage upgrade
    fraud_rate: float = 0.05  # share of claims following a fraud pattern
    burst_rate: float = 0.01  # share of policies with a claim-frequency burst
    unknown_policy_rate: float = 0.005  # orphan claims per policy

    # transport faults (what the pipeline must survive)
    duplicate_rate: float = 0.02
    late_rate: float = 0.01
    late_mean_minutes: float = 30.0
    malformed_rate: float = 0.005

    def __post_init__(self) -> None:
        if self.policies < 1 or self.horizon_days < 30:
            raise ValueError("policies >= 1 and horizon_days >= 30")
        if self.start.tzinfo is None:
            raise ValueError("start must be timezone-aware")
        if self.late_mean_minutes <= 0:
            raise ValueError("late_mean_minutes must be > 0")
        for f in fields(self):
            if f.name.endswith("_rate") and not 0.0 <= getattr(self, f.name) <= 1.0:
                raise ValueError(f"{f.name} must be in [0, 1]")
