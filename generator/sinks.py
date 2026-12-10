"""Where emissions go. KafkaSink imports confluent-kafka lazily (optional extra `kafka`)."""

from __future__ import annotations

import base64
import json
import logging
from collections.abc import Callable
from pathlib import Path
from types import TracebackType
from typing import Any, Protocol, Self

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
        bootstrap_servers: str,
        schema_registry_url: str,
        schema_path: Path = SCHEMA_PATH,
        auto_register: bool = True,
    ) -> KafkaSink:
        from confluent_kafka import Producer
        from confluent_kafka.schema_registry import SchemaRegistryClient
        from confluent_kafka.schema_registry.avro import AvroSerializer
        from confluent_kafka.serialization import MessageField, SerializationContext

        serializer = AvroSerializer(
            SchemaRegistryClient({"url": schema_registry_url}),
            load_schema_str(schema_path),
            # Local demo only. In prod: auto.register=false, schemas registered by CI after a
            # compatibility check, producers use the latest registered version.
            conf={"auto.register.schemas": auto_register},
        )
        producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "enable.idempotence": True,  # no broker-level dups/reordering on retries
                "acks": "all",
                "linger.ms": 20,
                "compression.type": "zstd",
            }
        )

        def serialize(record: dict[str, Any], topic: str) -> bytes:
            out: bytes = serializer(record, SerializationContext(topic, MessageField.VALUE))
            return out

        return cls(topic, producer, serialize)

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
