from __future__ import annotations

import json
from datetime import timedelta

import pytest

from flink_jobs.core.processor import Kind, PolicyProcessor
from flink_jobs.core.serialize import to_json
from flink_jobs.core.state import PolicyState
from rules_engine import RulesEngine, load_rules
from rules_engine.registry import DEFAULT_CONFIG

from .conftest import claim, policy, ts

U = "00000000-0000-4000-8000-0000000000{:02d}".format
HOUR_MS = 3_600_000


@pytest.fixture
def proc() -> PolicyProcessor:
    return PolicyProcessor(RulesEngine(load_rules(DEFAULT_CONFIG)))


def kinds(result):
    return [o.kind for o in result.outputs]


def test_buffers_until_watermark_and_registers_timer(proc, envelope):
    st, env = PolicyState(), envelope(policy(U(1), ts(1)))
    r = proc.on_event(st, env, watermark_ms=None)
    assert r.outputs == [] and r.timer_ms == env.event_time_ms and st.pending == [env]


def test_out_of_order_within_bound_is_reordered(proc, envelope):
    """Claim arrives before its policy, both ahead of the watermark: no false alert."""
    st = PolicyState()
    c, p = envelope(claim(U(2), ts(20))), envelope(policy(U(1), ts(2)))
    proc.on_event(st, c, watermark_ms=None)
    proc.on_event(st, p, watermark_ms=None)
    r = proc.on_watermark(st, c.event_time_ms)
    assert [o.payload["event_type"] for o in r.outputs] == ["policy_created", "claim_opened"]
    assert r.outputs[1].payload["decision"] == "accept"
    assert st.pending == []


def test_late_beyond_bound_is_processed_flagged_and_copied(proc, envelope):
    """Policy arrives after the watermark passed its claim: claim already saw no policy."""
    st = PolicyState()
    c = envelope(claim(U(2), ts(20)))
    proc.on_event(st, c, watermark_ms=None)
    r1 = proc.on_watermark(st, c.event_time_ms + HOUR_MS)
    assert kinds(r1) == [Kind.VALIDATED, Kind.ALERT]
    assert r1.outputs[1].payload["failed_rules"][0]["reason"] == "policy not found"

    p = envelope(policy(U(1), ts(2)))
    r2 = proc.on_event(st, p, watermark_ms=c.event_time_ms + HOUR_MS)
    assert kinds(r2) == [Kind.VALIDATED, Kind.LATE] and r2.timer_ms is None
    assert r2.outputs[0].payload["is_late"] is True
    assert r2.outputs[1].payload["behind_watermark_ms"] > 0
    assert st.policy is not None  # late data still updates state: later claims are fine


def test_equal_timestamps_policy_first(proc, envelope):
    st = PolicyState()
    proc.on_event(st, envelope(claim(U(9), ts(5))), None)
    proc.on_event(st, envelope(policy(U(1), ts(5))), None)
    r = proc.on_watermark(st, envelope(policy(U(1), ts(5))).event_time_ms)
    assert [o.payload["event_type"] for o in r.outputs if o.kind is Kind.VALIDATED] == [
        "policy_created", "claim_opened",
    ]  # fmt: skip


def test_only_events_up_to_watermark_are_released(proc, envelope):
    st = PolicyState()
    early, later = envelope(policy(U(1), ts(1))), envelope(claim(U(2), ts(25)))
    proc.on_event(st, early, None)
    proc.on_event(st, later, None)
    r = proc.on_watermark(st, early.event_time_ms)
    assert len(r.outputs) == 1 and st.pending == [later]
    assert proc.on_watermark(st, early.event_time_ms).outputs == []


def test_alert_payload_and_json(proc, envelope):
    st = PolicyState()
    for env in [envelope(policy(U(1), ts(1))), envelope(claim(U(2), ts(20), "25000.00"))]:
        proc.on_event(st, env, None)
        r = proc.on_watermark(st, env.event_time_ms)
    alert = next(o.payload for o in r.outputs if o.kind is Kind.ALERT)
    assert alert["decision"] == "reject" and alert["max_severity"] == "HIGH"
    assert {f["rule_id"] for f in alert["failed_rules"]} == {
        "claim_exceeds_coverage", "suspicious_round_amount",
    }  # fmt: skip
    validated = json.loads(to_json(r.outputs[0].payload))
    assert validated["amount"] == "25000.00" and validated["event_time"].endswith("Z")
    assert validated["coverage_limit"] is None and validated["source"]["partition"] == 0


def test_claim_history_is_bounded(envelope):
    proc = PolicyProcessor(RulesEngine(load_rules(DEFAULT_CONFIG)), timedelta(days=10))
    st = PolicyState()
    for i, day in enumerate([1, 2, 3, 20]):
        env = envelope(claim(U(i), ts(day)))
        proc.on_event(st, env, None)
        proc.on_watermark(st, env.event_time_ms)
    assert [t.day for t in st.claim_opens] == [20]
