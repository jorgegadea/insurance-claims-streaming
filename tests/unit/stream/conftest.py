from __future__ import annotations

import io
import json
import struct
from datetime import UTC, date, datetime
from decimal import Decimal

import pytest
from fastavro import parse_schema, schemaless_writer

from flink_jobs.core.decoder import ConfluentAvroDecoder
from flink_jobs.core.envelope import Envelope, SourcePosition, parse
from generator.domain import claim_record, policy_record
from generator.serde import load_schema_str

SCHEMA_STR = load_schema_str()
SCHEMA = parse_schema(json.loads(SCHEMA_STR))
SCHEMA_ID = 1


def encode(record: dict, schema=SCHEMA, schema_id: int = SCHEMA_ID) -> bytes:
    buf = io.BytesIO()
    schemaless_writer(buf, schema, record)
    return b"\x00" + struct.pack(">I", schema_id) + buf.getvalue()


class StaticRegistry:
    def __init__(self, schemas: dict[int, str]):
        self.schemas, self.calls = schemas, 0

    def __call__(self, schema_id: int) -> str | None:
        self.calls += 1
        return self.schemas.get(schema_id)


@pytest.fixture
def registry() -> StaticRegistry:
    return StaticRegistry({SCHEMA_ID: SCHEMA_STR})


@pytest.fixture
def decoder(registry) -> ConfluentAvroDecoder:
    return ConfluentAvroDecoder(registry, SCHEMA_STR)


def ts(day: int, hour: int = 12, minute: int = 0) -> datetime:
    return datetime(2026, 3, day, hour, minute, tzinfo=UTC)


def policy(event_id: str, t: datetime, coverage: str = "10000.00", pid: str = "POL-1") -> dict:
    return policy_record(
        event_id, "policy_created", t, pid, product="auto", province="Asturias",
        coverage_limit=Decimal(coverage), annual_premium=Decimal("600.00"),
        start_date=date(2026, 1, 1), end_date=date(2026, 12, 31),
    )  # fmt: skip


def claim(event_id: str, t: datetime, amount: str = "1234.56", pid: str = "POL-1") -> dict:
    return claim_record(
        event_id, "claim_opened", t, pid, claim_id=f"C-{event_id}", amount=Decimal(amount),
        cause="glass",
    )  # fmt: skip


@pytest.fixture
def envelope(decoder):
    def _make(record: dict, offset: int = 0) -> Envelope:
        return parse(encode(record), decoder, SourcePosition(record["policy_id"], 0, offset))

    return _make
