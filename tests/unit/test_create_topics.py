from __future__ import annotations

import re
from pathlib import Path

from tools.create_topics import TOPICS, create

COMPOSE = Path(__file__).parents[2] / "docker-compose.yml"


def test_aws_topics_match_the_local_stack():
    """One contract: the rpk commands in docker-compose and TOPICS define the same topics."""
    text = COMPOSE.read_text(encoding="utf-8")
    local = {
        m.group(1): int(m.group(2))
        for m in re.finditer(r"create (insurance\.[a-z.]+)\s+-p (\d+)", text)
    }
    assert local == {t.name: t.partitions for t in TOPICS}
    assert "LogAppendTime" in text and "retention.ms=2592000000" in text
    raw = next(t for t in TOPICS if t.name == "insurance.events.raw")
    assert raw.config == {"retention.ms": "-1"}


class _Err:
    def __init__(self, name: str) -> None:
        self._name = name

    def name(self) -> str:
        return self._name


class _Future:
    def __init__(self, exc: Exception | None = None) -> None:
        self._exc = exc

    def result(self) -> None:
        if self._exc:
            raise self._exc


class FakeAdmin:
    def __init__(self, outcomes):
        self.outcomes, self.requested = outcomes, []

    def create_topics(self, new_topics, operation_timeout):
        self.requested = new_topics
        return {t["name"]: _Future(self.outcomes.get(t["name"])) for t in new_topics}


def test_create_is_idempotent_and_reports_errors():
    admin = FakeAdmin(
        {
            "insurance.alerts": Exception(_Err("TOPIC_ALREADY_EXISTS")),
            "insurance.events.late": Exception(_Err("POLICY_VIOLATION")),
        }
    )
    out = create(admin, TOPICS, lambda name, num_partitions, config: {"name": name})
    assert out["insurance.events.raw"] == "created"
    assert out["insurance.alerts"] == "exists"
    assert out["insurance.events.late"].startswith("error")
    assert len(admin.requested) == len(TOPICS)
