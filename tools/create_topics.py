"""Create the pipeline topics (idempotent). On AWS: MSK Serverless over IAM, from the tools task.

    python -m tools.create_topics            # bootstrap/auth from $KAFKA_BOOTSTRAP/$KAFKA_AUTH

Locally docker-compose's `topics` service creates the same set with rpk; TOPICS below is the
single definition for AWS and is checked against docker-compose.yml by a unit test.
MSK Serverless allows only a few topic configs (retention, timestamp type, cleanup policy...);
every config used here is one of them. Replication is managed by the service.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

from clients.kafka import KafkaSettings

OUTPUT = {"message.timestamp.type": "LogAppendTime"}  # retention by wall clock


@dataclass(frozen=True)
class TopicSpec:
    name: str
    partitions: int
    config: dict[str, str] = field(default_factory=dict)


TOPICS = (
    # CreateTime = event_time of a simulated past year: time retention would drop it at once
    TopicSpec("insurance.events.raw", 3, {"retention.ms": "-1"}),
    TopicSpec("insurance.events.validated", 3, OUTPUT),
    TopicSpec("insurance.alerts", 1, OUTPUT),
    TopicSpec("insurance.events.late", 1, OUTPUT),
    TopicSpec("insurance.events.dlq", 1, {**OUTPUT, "retention.ms": "2592000000"}),
)


def create(admin: Any, topics: Sequence[TopicSpec], new_topic: Any) -> dict[str, str]:
    """name -> created | exists | error: <msg>. `new_topic` is confluent_kafka's NewTopic."""
    futures = admin.create_topics(
        [new_topic(t.name, num_partitions=t.partitions, config=dict(t.config)) for t in topics],
        operation_timeout=30,
    )
    out: dict[str, str] = {}
    for name, fut in futures.items():
        try:
            fut.result()
            out[name] = "created"
        except Exception as exc:  # noqa: BLE001 - KafkaException wraps the error code
            code = getattr(exc.args[0], "name", lambda: "")() if exc.args else ""
            out[name] = "exists" if code == "TOPIC_ALREADY_EXISTS" else f"error: {exc}"
    return out


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--bootstrap-servers", default=None, help="default: $KAFKA_BOOTSTRAP")
    a = p.parse_args(argv)

    from confluent_kafka.admin import AdminClient, NewTopic

    kafka = KafkaSettings.from_env("redpanda:9092").with_bootstrap(a.bootstrap_servers)
    result = create(AdminClient(kafka.librdkafka()), TOPICS, NewTopic)
    for name, status in result.items():
        print(f"{name:<30} {status}")
    return 1 if any(s.startswith("error") for s in result.values()) else 0


if __name__ == "__main__":
    sys.exit(main())
