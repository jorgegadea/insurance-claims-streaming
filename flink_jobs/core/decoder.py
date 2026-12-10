"""Schema-registry Avro decoding with writer/reader schema resolution.

The wire format (Confluent locally, AWS Glue on AWS) is a Strategy from clients.wire; the
writer schema is fetched from the registry by id (cached) and the body is resolved against
our *reader* schema (v1). A producer on a newer, BACKWARD-compatible schema version is
therefore absorbed here without redeploying the job.

Error policy (important for a streaming job):
- poison message (foreign header, undecodable body, unknown schema id) -> DecodeError -> DLQ
- registry unreachable (transient) -> exception propagates -> task fails and restarts from the
  last checkpoint. Sending those to the DLQ would silently drop good data during an outage.
"""

from __future__ import annotations

import io
import json
from collections.abc import Callable
from typing import Any

from fastavro import parse_schema, schemaless_reader

from clients.registry import ConfluentRegistry
from clients.wire import WIRE_FORMATS, DecodeError, SchemaId, WireFormat, wire_format

# Stable DLQ reason codes (stage=deserialize). Metrics pre-register one counter per code.
DECODE_REASONS = (
    "empty_value",
    *(w.reason for w in WIRE_FORMATS.values()),
    "avro_decode_error",
    "unknown_schema_id",
)

SchemaFetcher = Callable[[Any], str | None]  # None => schema id does not exist

__all__ = ["DECODE_REASONS", "AvroDecoder", "ConfluentAvroDecoder", "DecodeError"]


def http_schema_fetcher(registry_url: str, timeout: float = 5.0) -> SchemaFetcher:
    """Confluent-compatible REST registry (Redpanda, Confluent, Karapace)."""
    return ConfluentRegistry(registry_url, timeout).fetch


class AvroDecoder:
    def __init__(self, fetch: SchemaFetcher, reader_schema: str,
                 wire: str | WireFormat = "confluent") -> None:  # fmt: skip
        self._fetch = fetch
        self._wire = wire_format(wire) if isinstance(wire, str) else wire
        self._reader = parse_schema(json.loads(reader_schema))
        self._writers: dict[SchemaId, Any] = {}

    @property
    def wire(self) -> WireFormat:
        return self._wire

    def decode(self, data: bytes | None) -> dict[str, Any]:
        if not data:
            raise DecodeError("empty_value")
        schema_id, body = self._wire.split(data)
        writer = self._writer(schema_id)
        try:
            decoded = schemaless_reader(io.BytesIO(body), writer, self._reader)
            if not isinstance(decoded, dict):
                raise TypeError(f"expected a record, got {type(decoded).__name__}")
            record: dict[str, Any] = decoded
        except Exception as exc:  # fastavro raises a variety of errors on garbage
            raise DecodeError("avro_decode_error", f"{type(exc).__name__}: {exc}") from exc
        record["event_id"] = str(record["event_id"])  # uuid logicalType -> uuid.UUID
        return record

    def _writer(self, schema_id: SchemaId) -> Any:
        if schema_id not in self._writers:
            schema_str = self._fetch(schema_id)
            if schema_str is None:
                raise DecodeError("unknown_schema_id", str(schema_id))
            self._writers[schema_id] = parse_schema(json.loads(schema_str))
        return self._writers[schema_id]


class ConfluentAvroDecoder(AvroDecoder):
    """Back-compat name for the local stack."""

    def __init__(self, fetch: SchemaFetcher, reader_schema: str) -> None:
        super().__init__(fetch, reader_schema, "confluent")
