from __future__ import annotations

from datetime import date

import pytest

from spark_jobs.gold import NA_DATE_KEY, UNKNOWN_SK, build_gold, dim_date
from spark_jobs.silver import claim_updates, parse_alerts, parse_validated

from .conftest import claim_ev, iso, policy_ev

EVENTS = [
    policy_ev("p1", iso(1, month=1), "10000.00"),
    policy_ev("p2", iso(1, month=3), "20000.00", etype="policy_updated"),  # coverage upgrade
    claim_ev("c1", "claim_opened", iso(10, month=2), "CLM-A", "1000.00"),  # before upgrade
    claim_ev("c2", "claim_paid", iso(20, month=2), "CLM-A", "1000.00"),
    claim_ev("c3", "claim_opened", iso(10, month=4), "CLM-B", "15000.00"),  # after upgrade
    claim_ev(
        "c4",
        "claim_opened",
        iso(5, month=4),
        "CLM-X",
        "300.00",
        pid="POL-GHOST",
        decision="reject",
        rules=("claim_outside_policy_period",),
    ),
    policy_ev("p9", iso(1, month=6), pid="POL-9"),
    claim_ev("c9", "claim_opened", iso(20, month=5), "CLM-9", "100.00", pid="POL-9"),  # early
]


@pytest.fixture(scope="module")
def gold(spark):
    from .conftest import validated  # noqa: F401  (keep import style consistent)

    rows = [(v, 0, i, None) for i, v in enumerate(EVENTS)]
    bronze = spark.createDataFrame(
        rows, "value string, _kafka_partition int, _kafka_offset long, _ingested_at timestamp"
    )
    events = parse_validated(bronze)
    alerts = parse_alerts(spark.createDataFrame([], bronze.schema))
    dlq = spark.createDataFrame(
        [],
        "stage string, reason string, event_id string, key string, "
        "raw_partition int, raw_offset long, dlq_time timestamp",
    )
    return build_gold(spark, events, claim_updates(events), alerts, dlq)


def test_dim_policy_scd2(gold):
    d = {(r.policy_id, r.version): r for r in gold["dim_policy"].collect()}
    v1, v2 = d[("POL-1", 1)], d[("POL-1", 2)]
    assert v1.valid_to == v2.valid_from and not v1.is_current and v2.is_current
    assert str(v2.coverage_limit) == "20000.00"
    assert d[("UNKNOWN", 0)].policy_sk == UNKNOWN_SK


def test_fact_claim_as_of_policy_version(gold):
    sk = {(r.policy_id, r.version): r.policy_sk for r in gold["dim_policy"].collect()}
    f = {r.claim_id: r for r in gold["fact_claim"].collect()}
    assert f["CLM-A"].policy_sk == sk[("POL-1", 1)]  # opened before the upgrade
    assert f["CLM-B"].policy_sk == sk[("POL-1", 2)]  # opened after the upgrade
    assert f["CLM-9"].policy_sk == sk[("POL-9", 1)]  # early-arriving fact -> first version
    assert f["CLM-X"].policy_sk == UNKNOWN_SK and f["CLM-X"].is_flagged
    assert f["CLM-A"].days_to_close == 10 and f["CLM-A"].closed_date_key == 20260220
    assert f["CLM-B"].closed_date_key == NA_DATE_KEY and f["CLM-B"].status == "open"


def test_no_null_foreign_keys(gold):
    fact = gold["fact_claim"]
    assert fact.where("policy_sk IS NULL OR opened_date_key IS NULL "
                      "OR closed_date_key IS NULL").count() == 0  # fmt: skip
    keys = {r.date_key for r in gold["dim_date"].select("date_key").collect()}
    for r in fact.collect():
        assert r.opened_date_key in keys and r.closed_date_key in keys


def test_monthly_kpis(gold):
    k = {(r.year_month, r.product): r for r in gold["agg_claims_monthly"].collect()}
    feb = k[(202602, "auto")]
    assert (feb.n_claims, feb.n_paid, str(feb.paid_total)) == (1, 1, "1000.00")
    assert k[(202604, "unknown")].flagged_rate == 1.0


def test_dim_date_has_na_member(spark):
    d = dim_date(spark, date(2026, 1, 1), date(2026, 1, 31))
    assert d.count() == 32 and d.where(f"date_key = {NA_DATE_KEY}").count() == 1
