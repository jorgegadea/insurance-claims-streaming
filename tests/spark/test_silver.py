from __future__ import annotations

import random
from decimal import Decimal

from spark_jobs.silver import merge_claims, merge_insert_only, parse_validated, upsert_validated

from .conftest import claim_ev, iso, policy_ev

EVENTS = [
    policy_ev("p1", iso(1)),
    claim_ev("c1", "claim_opened", iso(10), "CLM-1", "1000.00"),
    claim_ev("c2", "claim_updated", iso(12), "CLM-1", "1200.00"),
    claim_ev("c3", "claim_updated", iso(14), "CLM-1", "900.00"),
    claim_ev("c4", "claim_paid", iso(20), "CLM-1", "900.00"),
    claim_ev(
        "c5",
        "claim_opened",
        iso(11),
        "CLM-2",
        "5000.00",
        decision="flag",
        rules=("suspicious_round_amount",),
    ),
    claim_ev("c6", "claim_rejected", iso(15), "CLM-2", None),
    claim_ev("c7", "claim_opened", iso(25), "CLM-3", "300.00"),  # still open
]


def rows(spark, path, key):
    return sorted(
        (r.asDict() for r in spark.read.format("delta").load(path).collect()), key=lambda r: r[key]
    )


def test_parse_types(bronze):
    df = parse_validated(bronze(EVENTS))
    r = df.where("event_id = 'c5'").first()
    assert r.amount == Decimal("5000.00") and r.event_time.day == 11
    assert r.failed_rule_ids == ["suspicious_round_amount"] and r.decision == "flag"
    p = df.where("event_id = 'p1'").first()
    assert p.coverage_limit == Decimal("10000.00") and str(p.end_date) == "2026-12-31"
    assert df.schema["amount"].dataType.simpleString() == "decimal(12,2)"


def test_unparseable_rows_dropped(bronze):
    assert parse_validated(bronze(["not json", EVENTS[0]])).count() == 1


def test_claims_state(spark, bronze, tmp_path):
    path = str(tmp_path / "claims")
    merge_claims(spark, parse_validated(bronze(EVENTS)), path)
    by_id = {r["claim_id"]: r for r in rows(spark, path, "claim_id")}
    c1 = by_id["CLM-1"]
    assert (c1["status"], c1["current_amount"], c1["paid_amount"]) == (
        "paid",
        Decimal("900.00"),
        Decimal("900.00"),
    )
    assert c1["opened_amount"] == Decimal("1000.00") and c1["cause"] == "glass"
    c2 = by_id["CLM-2"]
    assert c2["status"] == "rejected" and c2["open_decision"] == "flag"
    assert c2["current_amount"] == Decimal("5000.00") and c2["paid_amount"] is None
    c3 = by_id["CLM-3"]
    assert c3["status"] == "open" and c3["closed_at"] is None


def test_claims_merge_is_order_and_batch_independent(spark, bronze, tmp_path):
    """Any arrival order, any micro-batch split, plus a replayed batch: same final state."""
    expected_path = str(tmp_path / "expected")
    merge_claims(spark, parse_validated(bronze(EVENTS)), expected_path)
    expected = rows(spark, expected_path, "claim_id")

    rng = random.Random(3)
    for run in range(4):
        evs = EVENTS[:]
        rng.shuffle(evs)
        cuts = sorted(rng.sample(range(1, len(evs)), 3))
        batches = [evs[a:b] for a, b in zip([0, *cuts], [*cuts, len(evs)], strict=True)]
        batches.append(batches[1])  # foreachBatch replay after a failure
        path = str(tmp_path / f"run{run}")
        for b in batches:
            merge_claims(spark, parse_validated(bronze(b)), path)
        assert rows(spark, path, "claim_id") == expected, f"run {run}: {batches}"


def test_events_insert_only_is_idempotent(spark, bronze, tmp_path):
    path = str(tmp_path / "events")
    df = parse_validated(bronze([*EVENTS, EVENTS[0]]))  # duplicate inside the batch too
    merge_insert_only(spark, df, path, "event_id")
    merge_insert_only(spark, df, path, "event_id")
    assert spark.read.format("delta").load(path).count() == len(EVENTS)


def test_upsert_validated_writes_both_tables(spark, bronze, tmp_path):
    ev, cl = str(tmp_path / "e"), str(tmp_path / "c")
    upsert_validated(spark, bronze(EVENTS), ev, cl)
    assert spark.read.format("delta").load(ev).count() == len(EVENTS)
    assert spark.read.format("delta").load(cl).count() == 3
