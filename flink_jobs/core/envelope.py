"""Parsed event + where it came from (lineage travels to Silver and to the DLQ)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from flink_jobs.core.decoder import ConfluentAvroDecoder
from rules_engine.mapping import event_from_record
from rules_engine.models import InsuranceEvent


@dataclass(frozen=True, slots=True)
class SourcePosition:
    key: str | None
    partition: int | None
    offset: int | None


@dataclass(frozen=True, slots=True)
class Envelope:
    record: dict[str, Any]  # decoded Avro record (original fields, incl. product/province...)
    event: InsuranceEvent  # domain view used by the rules engine
    source: SourcePosition

    @property
    def event_time_ms(self) -> int:
        return int(self.event.event_time.timestamp() * 1000)

    @property
    def sort_key(self) -> tuple[int, int, str]:
        """Deterministic order for equal timestamps: policy events before claims."""
        return (self.event_time_ms, 1 if self.event.event_type.is_claim else 0, self.event.event_id)


def parse(raw: bytes | None, decoder: ConfluentAvroDecoder, source: SourcePosition) -> Envelope:
    """Raises DecodeError (structure) or InvalidEventError (semantics); both go to the DLQ."""
    record = decoder.decode(raw)
    return Envelope(record=record, event=event_from_record(record), source=source)
