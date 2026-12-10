"""Schema-registry wire formats (Strategy): how a record says which schema wrote it.

- Confluent (Redpanda, Confluent, Karapace):  0x00 | schema id (4B big-endian) | Avro body
- AWS Glue Schema Registry:  0x03 | compression (0x00 none, 0x05 zlib) | schema version
  UUID (16B) | Avro body

Consumers call `split`, producers call `frame`; both are pure and unit-tested.
"""

from __future__ import annotations

import struct
import uuid
import zlib
from abc import ABC, abstractmethod
from typing import ClassVar

SchemaId = int | str


class DecodeError(Exception):
    """Poison message. `reason` is a stable DLQ code."""

    def __init__(self, reason: str, detail: str = "") -> None:
        self.reason = reason
        self.detail = detail
        super().__init__(f"{reason}: {detail}" if detail else reason)


class WireFormat(ABC):
    name: ClassVar[str]
    reason: ClassVar[str]  # DLQ code for a header that is not ours

    @abstractmethod
    def split(self, data: bytes) -> tuple[SchemaId, bytes]:
        """(schema id, Avro body). Raises DecodeError(self.reason) on a foreign header."""

    @abstractmethod
    def frame(self, schema_id: SchemaId, body: bytes) -> bytes:
        """Inverse of split."""


class ConfluentWire(WireFormat):
    name = "confluent"
    reason = "not_confluent_avro"
    MAGIC = 0x00
    HEADER = 5

    def split(self, data: bytes) -> tuple[SchemaId, bytes]:
        if len(data) < self.HEADER or data[0] != self.MAGIC:
            raise DecodeError(self.reason, f"first byte 0x{data[:1].hex()}")
        (schema_id,) = struct.unpack(">I", data[1 : self.HEADER])
        return int(schema_id), data[self.HEADER :]

    def frame(self, schema_id: SchemaId, body: bytes) -> bytes:
        return bytes([self.MAGIC]) + struct.pack(">I", int(schema_id)) + body


class GlueWire(WireFormat):
    name = "glue"
    reason = "not_glue_avro"
    VERSION = 0x03
    NONE, ZLIB = 0x00, 0x05
    HEADER = 18

    def split(self, data: bytes) -> tuple[SchemaId, bytes]:
        if (
            len(data) < self.HEADER
            or data[0] != self.VERSION
            or data[1]
            not in (
                self.NONE,
                self.ZLIB,
            )
        ):
            raise DecodeError(self.reason, f"header 0x{data[:2].hex()}")
        version_id = str(uuid.UUID(bytes=bytes(data[2 : self.HEADER])))
        body = data[self.HEADER :]
        if data[1] == self.ZLIB:
            try:
                body = zlib.decompress(body)
            except zlib.error as exc:
                raise DecodeError(self.reason, f"bad zlib body: {exc}") from exc
        return version_id, body

    def frame(self, schema_id: SchemaId, body: bytes) -> bytes:
        return bytes([self.VERSION, self.NONE]) + uuid.UUID(str(schema_id)).bytes + body


WIRE_FORMATS: dict[str, WireFormat] = {w.name: w for w in (ConfluentWire(), GlueWire())}


def wire_format(name: str) -> WireFormat:
    if name not in WIRE_FORMATS:
        raise ValueError(f"unknown wire format {name!r}; expected one of {sorted(WIRE_FORMATS)}")
    return WIRE_FORMATS[name]
