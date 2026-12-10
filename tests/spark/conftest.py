from __future__ import annotations

import json
import os
import sys
from datetime import UTC, datetime

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("delta")

from spark_jobs.session import build_spark


@pytest.fixture(scope="session")
def spark():
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)  # workers = same interpreter
    s = build_spark("tests", master="local[2]")
    yield s
    s.stop()


def iso(day: int, hour: int = 12, month: int = 3) -> str:
    t = datetime(2026, month, day, hour, 0, tzinfo=UTC)
    return t.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def validated(event_id: str, event_type: str, t: str, policy_id: str = "POL-1", **kw) -> str:
    """One JSON value as written by the Flink job (flink_jobs/core/serialize.py)."""
    base = {
        "event_id": event_id,
        "event_type": event_type,
        "event_time": t,
        "policy_id": policy_id,
        "product": None,
        "province": None,
        "coverage_limit": None,
        "annual_premium": None,
        "start_date": None,
        "end_date": None,
        "claim_id": None,
        "amount": None,
        "cause": None,
        "decision": "accept",
        "failed_rules": [],
        "is_late": False,
        "source": {"partition": 0, "offset": 0},
    }
    return json.dumps(base | kw)


def policy_ev(event_id: str, t: str, coverage: str = "10000.00", pid: str = "POL-1",
              etype: str = "policy_created") -> str:  # fmt: skip
    return validated(
        event_id,
        etype,
        t,
        pid,
        product="auto",
        province="Asturias",
        coverage_limit=coverage,
        annual_premium="600.00",
        start_date="2026-01-01",
        end_date="2026-12-31",
    )


def claim_ev(event_id: str, etype: str, t: str, claim_id: str, amount: str | None,
             pid: str = "POL-1", decision: str = "accept", rules: tuple[str, ...] = ()) -> str:  # fmt: skip
    return validated(
        event_id,
        etype,
        t,
        pid,
        claim_id=claim_id,
        amount=amount,
        cause="glass" if etype == "claim_opened" else None,
        decision=decision,
        failed_rules=[
            {"rule_id": r, "rule_version": 1, "severity": "HIGH", "reason": "x", "metadata": {}}
            for r in rules
        ],
    )


@pytest.fixture
def bronze(spark):
    """Build a bronze-shaped DataFrame from JSON values."""

    def _make(values: list[str]):
        rows = [(v, 0, i, datetime(2026, 12, 10, tzinfo=UTC)) for i, v in enumerate(values)]
        return spark.createDataFrame(
            rows, "value string, _kafka_partition int, _kafka_offset long, _ingested_at timestamp"
        )

    return _make
