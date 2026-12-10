"""Where emissions go. KafkaSink imports confluent-kafka lazily (optional extra `kafka`)."""

from __future__ import annotations

import base64
import io
import json
import logging
from collections.abc import Callable
from pathlib import Path
from types import TracebackType
from typing import Any, Protocol, Self

from clients.kafka import KafkaSettings
from clients.registry import RegistrySettings
from clients.schema import SUBJECT_SUFFIX
from clients.wire import SchemaId, WireFormat
from generator.faults import Emission
from generator.serde import SCHEMA_PATH, json_default, load_schema_str

log = logging.getLogger(__name__)


class Sink(Protocol):
    def send(self, emission: Emission) -> None: ...
    def close(self) -> None: ...


class _ContextSink:
    def close(self) -> None:  # pragma: no cover - overridden
        raise NotImplementedError

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self, et: type[BaseException] | None, ev: BaseException | None, tb: TracebackType | None
    ) -> None:
        self.close()


class JsonlSink(_ContextSink):
    """One JSON object per emission. For offline runs, notebooks and tests."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fh = self.path.open("w", encoding="utf-8")

    def send(self, emission: Emission) -> None:
        line: dict[str, Any] = {"key": emission.key}
        if emission.raw is not None:
            line["raw_b64"] = base64.b64encode(emission.raw).decode()
        else:
            line["value"] = emission.record
        self._fh.write(json.dumps(line, default=json_default) + "\n")

    def close(self) -> None:
        self._fh.close()


def avro_serializer(schema_str: str, schema_id: SchemaId,
                    wire: WireFormat) -> Callable[[dict[str, Any], str], bytes]:  # fmt: skip
    """Avro binary body framed with the registry's wire format (Confluent or Glue)."""
    from fastavro import parse_schema, schemaless_writer

    parsed = parse_schema(json.loads(schema_str))

    def serialize(record: dict[str, Any], _topic: str) -> bytes:
        buf = io.BytesIO()
        schemaless_writer(buf, parsed, record)
        return wire.frame(schema_id, buf.getvalue())

    return serialize


class ProducerLike(Protocol):
    def produce(
        self, topic: str, *, key: bytes, value: bytes, timestamp: int, on_delivery: Any
    ) -> None: ...
    def poll(self, timeout: float) -> int: ...
    def flush(self, timeout: float) -> int: ...


class KafkaSink(_ContextSink):
    """Avro + Schema Registry producer. Key = policy_id => per-policy ordering per partition."""

    def __init__(
        self,
        topic: str,
        producer: ProducerLike,
        serialize: Callable[[dict[str, Any], str], bytes],
    ) -> None:
        self.topic = topic
        self._producer = producer
        self._serialize = serialize
        self.delivered = 0
        self.failed = 0

    @classmethod
    def from_config(
        cls,
        topic: str,
        kafka: KafkaSettings,
        registry: RegistrySettings,
        schema_path: Path = SCHEMA_PATH,
        auto_register: bool = True,
        producer: ProducerLike | None = None,
        glue_client: Any = None,
    ) -> KafkaSink:
        """Local: Redpanda + Confluent framing. AWS: MSK IAM + Glue framing. Same code."""
        reg = registry.build(glue_client)
        schema_str = load_schema_str(schema_path)
        # Local demo registers on first use. On AWS the schema is created by Terraform
        # (compatibility enforced by the registry) and producers only look it up.
        schema_id = reg.id_for(f"{topic}{SUBJECT_SUFFIX}", schema_str, auto_register)
        if producer is None:  # pragma: no cover - real client
            from confluent_kafka import Producer

            producer = Producer(
                kafka.librdkafka(
                    conf={
                        "enable.idempotence": True,  # no broker dups/reordering on retries
                        "acks": "all",
                        "linger.ms": 20,
                        "compression.type": "zstd",
                    }
                )
            )
        return cls(topic, producer, avro_serializer(schema_str, schema_id, reg.wire))

    def send(self, emission: Emission) -> None:
        if emission.raw is not None:
            value = emission.raw
        else:
            assert emission.record is not None
            value = self._serialize(emission.record, self.topic)
        while True:
            try:
                self._producer.produce(
                    self.topic,
                    key=emission.key.encode(),
                    value=value,
                    timestamp=emission.timestamp_ms,
                    on_delivery=self._on_delivery,
                )
                break
            except BufferError:  # local queue full: serve callbacks and retry
                self._producer.poll(0.5)
        self._producer.poll(0)

    def _on_delivery(self, err: Any, msg: Any) -> None:
        if err is not None:
            self.failed += 1
            log.error("delivery failed: %s", err)
        else:
            self.delivered += 1

    def close(self) -> None:
        remaining = self._producer.flush(30)
        if remaining or self.failed:
            raise RuntimeError(f"kafka: {remaining} undelivered, {self.failed} failed")
