"""Confluent wire-format Avro decoding with writer/reader schema resolution.

Wire format: magic byte 0x00 | 4-byte big-endian schema id | Avro binary body.
The *writer* schema is fetched from Schema Registry by id (cached); the body is resolved
against our *reader* schema (v1). A producer on a newer, BACKWARD-compatible schema version
is therefore absorbed here without redeploying the job.

Error policy (important for a streaming job):
- poison message (bad magic, undecodable body, unknown schema id) -> DecodeError -> DLQ
- registry unreachable (transient) -> exception propagates -> task fails and restarts from the
  last checkpoint. Sending those to the DLQ would silently drop good data during an outage.
"""

from __future__ import annotations

import io
import json
import struct
import urllib.error
import urllib.request
from collections.abc import Callable
from typing import Any

from fastavro import parse_schema, schemaless_reader

MAGIC_BYTE = 0
HEADER_SIZE = 5

# Stable DLQ reason codes (stage=deserialize). Metrics pre-register one counter per code.
DECODE_REASONS = ("empty_value", "not_confluent_avro", "avro_decode_error", "unknown_schema_id")

SchemaFetcher = Callable[[int], str | None]  # None => schema id does not exist


class DecodeError(Exception):
    """Poison message. `reason` is a stable DLQ code."""

    def __init__(self, reason: str, detail: str = "") -> None:
        self.reason = reason
        self.detail = detail
        super().__init__(f"{reason}: {detail}" if detail else reason)


def http_schema_fetcher(registry_url: str, timeout: float = 5.0) -> SchemaFetcher:
    base = registry_url.rstrip("/")

    def fetch(schema_id: int) -> str | None:
        try:
            with urllib.request.urlopen(f"{base}/schemas/ids/{schema_id}", timeout=timeout) as r:
                schema: str = json.loads(r.read())["schema"]
                return schema
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None
            raise  # 5xx etc.: transient, let the job restart

    return fetch


class ConfluentAvroDecoder:
    def __init__(self, fetch: SchemaFetcher, reader_schema: str) -> None:
        self._fetch = fetch
        self._reader = parse_schema(json.loads(reader_schema))
        self._writers: dict[int, Any] = {}

    def decode(self, data: bytes | None) -> dict[str, Any]:
        if not data:
            raise DecodeError("empty_value")
        if len(data) < HEADER_SIZE or data[0] != MAGIC_BYTE:
            raise DecodeError("not_confluent_avro", f"first byte 0x{data[0]:02x}")
        (schema_id,) = struct.unpack(">I", data[1:HEADER_SIZE])
        writer = self._writer(schema_id)
        try:
            decoded = schemaless_reader(io.BytesIO(data[HEADER_SIZE:]), writer, self._reader)
            if not isinstance(decoded, dict):
                raise TypeError(f"expected a record, got {type(decoded).__name__}")
            record: dict[str, Any] = decoded
        except Exception as exc:  # fastavro raises a variety of errors on garbage
            raise DecodeError("avro_decode_error", f"{type(exc).__name__}: {exc}") from exc
        record["event_id"] = str(record["event_id"])  # uuid logicalType -> uuid.UUID
        return record

    def _writer(self, schema_id: int) -> Any:
        if schema_id not in self._writers:
            schema_str = self._fetch(schema_id)
            if schema_str is None:
                raise DecodeError("unknown_schema_id", str(schema_id))
            self._writers[schema_id] = parse_schema(json.loads(schema_str))
        return self._writers[schema_id]
