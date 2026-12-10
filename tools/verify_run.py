"""Check what the running pipeline wrote to Kafka against the generator's ground truth.

    python -m tools.verify_run --labels /data/run/labels.jsonl --summary /data/run/summary.json

Reads the output topics with isolation.level=read_committed (Flink's KafkaSink is
transactional: only checkpoint-committed records are visible), then checks:
  1. no duplicate leaked into validated (dedup)
  2. every valid event validated (minus events still buffered awaiting the watermark)
  3. every malformed record in the DLQ, with the expected reason
  4. every injected fraud raised its expected rule (recall); strict on policies without
     beyond-bound late events, reported for the rest
Exit code 1 if a check fails.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from collections import Counter
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any

from clients.kafka import KafkaSettings

TOPICS = {
    "validated": "insurance.events.validated",
    "alerts": "insurance.alerts",
    "late": "insurance.events.late",
    "dlq": "insurance.events.dlq",
}
DLQ_REASON = {
    "corrupt_bytes": "not_confluent_avro",
    "json_payload": "not_confluent_avro",
    "negative_amount": "negative_amount",
    "payload_type_mismatch": "payload_type_mismatch",
    "invalid_policy_period": "invalid_policy_period",
}
# Events newer than the last watermark stay buffered once the producer stops (watermark =
# min over partitions of max timestamp - bound). A few dozen at most with 3 partitions.
MAX_PENDING = 50


def consume(
    kafka: KafkaSettings, expected_valid: int, timeout_s: float, idle_s: float
) -> dict[str, list[dict[str, Any]]]:
    from confluent_kafka import Consumer

    c = Consumer(kafka.librdkafka({
        "group.id": f"verify-{uuid.uuid4()}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "isolation.level": "read_committed",
    }))  # fmt: skip
    by_topic = {t: k for k, t in TOPICS.items()}
    c.subscribe(list(TOPICS.values()))
    out: dict[str, list[dict[str, Any]]] = {k: [] for k in TOPICS}
    start = last = time.monotonic()
    try:
        while True:
            msg = c.poll(1.0)
            now = time.monotonic()
            if msg is not None and msg.error() is None:
                topic, value = msg.topic(), msg.value()
                if topic is not None and value is not None:  # skip tombstones
                    out[by_topic[topic]].append(json.loads(value))
                last = now
            done = len(out["validated"]) >= expected_valid - MAX_PENDING
            if (done and now - last > idle_s) or now - start > timeout_s:
                return out
    finally:
        c.close()


def check(
    out: dict[str, list[dict[str, Any]]], labels: Sequence[dict[str, Any]], summary: dict[str, int]
) -> tuple[list[str], list[str]]:
    lines, failures = [], []
    faults = Counter(summary)
    expected_valid = summary["emissions"] - faults["fault:duplicate"] - faults["fault:malformed"]

    ids = [v["event_id"] for v in out["validated"]]
    leaked = len(ids) - len(set(ids))
    pending = expected_valid - len(set(ids))
    lines.append(f"validated: {len(set(ids))}/{expected_valid} unique  (dups leaked: {leaked}, "
                 f"still buffered: {pending})")  # fmt: skip
    if leaked:
        failures.append(f"{leaked} duplicates leaked into validated")
    if not 0 <= pending <= MAX_PENDING:
        failures.append(f"{pending} valid events missing")

    decisions = Counter(v["decision"] for v in out["validated"])
    lines.append(f"decisions: {dict(decisions)}")

    malformed = [r for r in labels if "fault:malformed" in r["labels"]]
    want = Counter(DLQ_REASON[r["labels"][-1].rsplit(":", 1)[-1]] for r in malformed)
    got = Counter(d["reason"] for d in out["dlq"])
    lines.append(f"dlq: {sum(got.values())}/{len(malformed)} by reason {dict(got)}")
    if got != want:
        failures.append(f"dlq mismatch: expected {dict(want)}, got {dict(got)}")

    late_policies = {r["policy_id"] for r in labels if "fault:late" in r["labels"]}
    fired = {a["event_id"]: {f["rule_id"] for f in a["failed_rules"]} for a in out["alerts"]}
    expected = [r for r in labels if r["expected_rules"] and "fault:duplicate" not in r["labels"]]
    hit = [r for r in expected if set(r["expected_rules"]) <= fired.get(r["event_id"], set())]
    clean = [r for r in expected if r["policy_id"] not in late_policies]
    clean_hit = [r for r in clean if r in hit]
    lines.append(f"fraud recall: {len(hit)}/{len(expected)} overall, "
                 f"{len(clean_hit)}/{len(clean)} on policies without late events")  # fmt: skip
    if len(clean_hit) != len(clean):
        failures.append(f"missed {len(clean) - len(clean_hit)} expected alerts")

    rules = Counter(f["rule_id"] for a in out["alerts"] for f in a["failed_rules"])
    lines.append(f"alerts: {len(out['alerts'])} by rule {dict(rules)}")
    lines.append(f"late (behind watermark on arrival): {len(out['late'])}, "
                 f"injected late: {faults['fault:late']}")  # fmt: skip
    return lines, failures


def _jsonl(path: Path) -> Iterable[dict[str, Any]]:
    with path.open(encoding="utf-8") as fh:
        for line in fh:
            yield json.loads(line)


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--bootstrap-servers", default=None, help="default: $KAFKA_BOOTSTRAP")
    p.add_argument("--labels", type=Path, required=True)
    p.add_argument("--summary", type=Path, required=True)
    p.add_argument("--timeout", type=float, default=240)
    p.add_argument("--idle", type=float, default=15)
    a = p.parse_args(argv)

    labels = list(_jsonl(a.labels))
    summary = json.loads(a.summary.read_text(encoding="utf-8"))
    faults = Counter(summary)
    expected_valid = summary["emissions"] - faults["fault:duplicate"] - faults["fault:malformed"]
    kafka = KafkaSettings.from_env("redpanda:9092").with_bootstrap(a.bootstrap_servers)
    out = consume(kafka, expected_valid, a.timeout, a.idle)

    lines, failures = check(out, labels, summary)
    print("\n".join(["== pipeline vs ground truth ==", *lines]))
    for f in failures:
        print(f"FAIL: {f}")
    print("OK" if not failures else f"{len(failures)} check(s) failed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
