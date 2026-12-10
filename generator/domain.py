"""Product profiles and Avro-shaped record builders (schema insurance_event.v1)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

CENT = Decimal("0.01")


@dataclass(frozen=True, slots=True)
class ProductProfile:
    name: str
    weight: float
    coverage_options: tuple[int, ...]
    premium_rate: float  # annual premium = coverage * rate
    claims_per_year: float  # Poisson rate
    amount_mu: float  # claim amount ~ lognormal(mu, sigma)
    amount_sigma: float
    causes: tuple[str, ...]


PRODUCTS: tuple[ProductProfile, ...] = (
    ProductProfile(
        "auto", 0.50, (3_000, 6_000, 10_000, 20_000), 0.06, 0.6, 7.0, 0.9,
        ("collision", "glass", "theft", "vandalism"),
    ),
    ProductProfile(
        "home", 0.35, (50_000, 100_000, 200_000, 300_000), 0.003, 0.3, 7.3, 1.0,
        ("water_damage", "fire", "theft", "storm"),
    ),
    ProductProfile(
        "health", 0.15, (5_000, 10_000, 30_000), 0.05, 1.2, 6.0, 0.8,
        ("consultation", "surgery", "hospitalization", "diagnostics"),
    ),
)  # fmt: skip


def money(value: float | Decimal) -> Decimal:
    return Decimal(str(value)).quantize(CENT, rounding=ROUND_HALF_UP)


def policy_record(
    event_id: str,
    event_type: str,
    event_time: datetime,
    policy_id: str,
    *,
    product: str,
    province: str,
    coverage_limit: Decimal,
    annual_premium: Decimal,
    start_date: date,
    end_date: date,
) -> dict[str, Any]:
    return {
        "event_id": event_id,
        "event_type": event_type,
        "event_time": event_time,
        "policy_id": policy_id,
        "payload": {
            "product": product,
            "province": province,
            "coverage_limit": coverage_limit,
            "annual_premium": annual_premium,
            "start_date": start_date,
            "end_date": end_date,
        },
    }


def claim_record(
    event_id: str,
    event_type: str,
    event_time: datetime,
    policy_id: str,
    *,
    claim_id: str,
    amount: Decimal | None,
    cause: str | None = None,
) -> dict[str, Any]:
    return {
        "event_id": event_id,
        "event_type": event_type,
        "event_time": event_time,
        "policy_id": policy_id,
        "payload": {"claim_id": claim_id, "amount": amount, "cause": cause},
    }
