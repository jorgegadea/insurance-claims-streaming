from __future__ import annotations

import re
from datetime import UTC, date, datetime
from decimal import Decimal

import pytest

from rules_engine import EventType
from rules_engine.mapping import InvalidEventError, event_from_record

TS = datetime(2026, 5, 1, 10, 0, tzinfo=UTC)


def policy(**overrides):
    payload = {
        "product": "auto", "province": "Asturias",
        "coverage_limit": Decimal("10000.00"), "annual_premium": Decimal("600.00"),
        "start_date": date(2026, 1, 1), "end_date": date(2026, 12, 31),
    } | overrides  # fmt: skip
    return {"event_id": "e1", "event_type": "policy_created", "event_time": TS,
            "policy_id": "POL-1", "payload": payload}  # fmt: skip


def claim(event_type="claim_opened", **overrides):
    payload = {"claim_id": "C1", "amount": Decimal("100.00"), "cause": "glass"} | overrides
    return {"event_id": "e2", "event_type": event_type, "event_time": TS,
            "policy_id": "POL-1", "payload": payload}  # fmt: skip


def test_policy_maps():
    ev = event_from_record(policy())
    assert ev.event_type is EventType.POLICY_CREATED
    assert ev.coverage_limit == Decimal("10000.00") and ev.policy_end == date(2026, 12, 31)


def test_claim_maps():
    ev = event_from_record(claim())
    assert ev.claim_id == "C1" and ev.amount == Decimal("100.00")


def test_rejected_claim_without_amount_is_valid():
    assert event_from_record(claim("claim_rejected", amount=None)).amount is None


@pytest.mark.parametrize(
    ("record", "reason"),
    [
        (claim(amount=Decimal("-5")), "negative_amount"),
        (claim(amount=None), "missing_amount"),
        (claim("claim_paid", amount=None), "missing_amount"),
        (policy(end_date=date(2025, 1, 1)), "invalid_policy_period"),
        (policy(coverage_limit=Decimal(0)), "non_positive_coverage"),
        (claim() | {"payload": policy()["payload"]}, "payload_type_mismatch"),
        (policy() | {"payload": claim()["payload"]}, "payload_type_mismatch"),
        (claim() | {"payload": None}, "payload_type_mismatch"),
        (claim() | {"event_time": datetime(2026, 5, 1)}, "naive_event_time"),
        (claim() | {"event_type": "claim_teleported"}, "missing_or_invalid_field"),
        ({"event_id": "x"}, "missing_or_invalid_field"),
    ],
)
def test_semantic_errors_have_stable_reason(record, reason):
    with pytest.raises(InvalidEventError) as exc:
        event_from_record(record)
    assert exc.value.reason == reason


def test_reason_codes_are_catalogued():
    """Metrics pre-register one counter per code: an uncatalogued code would land in 'other'."""
    import inspect

    import clients.wire as wire
    import flink_jobs.core.decoder as dec
    import rules_engine.mapping as mp
    from flink_jobs.core.decoder import DECODE_REASONS
    from rules_engine.mapping import VALIDATION_REASONS

    for modules, catalog in (((dec, wire), DECODE_REASONS), ((mp,), VALIDATION_REASONS)):
        src = "".join(inspect.getsource(m) for m in modules)
        used = set(re.findall(r'(?:DecodeError|InvalidEventError)\("([a-z_]+)"', src))
        used |= set(re.findall(r'^\s+reason = "([a-z_]+)"', src, re.M))  # WireFormat.reason
        assert used == set(catalog), ([m.__name__ for m in modules], used ^ set(catalog))
