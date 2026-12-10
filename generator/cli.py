"""python -m generator --help"""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
from collections import Counter
from collections.abc import Sequence
from pathlib import Path

from clients.kafka import KafkaSettings
from clients.registry import RegistrySettings
from generator.config import GeneratorConfig
from generator.faults import Emission, FaultInjector
from generator.scenario import ScenarioBuilder
from generator.sinks import JsonlSink, KafkaSink, Sink


def build_emissions(cfg: GeneratorConfig) -> list[Emission]:
    return FaultInjector(cfg).apply(ScenarioBuilder(cfg).build())


def write_labels(emissions: Sequence[Emission], path: Path) -> None:
    """Ground truth, out-of-band. Never sent to Kafka."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for e in emissions:
            if not (e.labels or e.expected_rules):
                continue
            row = {
                "seq": e.seq,
                "event_id": e.event_id,
                "policy_id": e.key,
                "event_type": e.record["event_type"] if e.record else None,
                "labels": list(e.labels),
                "expected_rules": list(e.expected_rules),
                "late_by_seconds": int(e.late_by.total_seconds()),
            }
            fh.write(json.dumps(row) + "\n")


def summarize(emissions: Sequence[Emission]) -> dict[str, int]:
    c: Counter[str] = Counter()
    for e in emissions:
        c["emissions"] += 1
        c[f"type:{e.record['event_type']}" if e.record else "type:<raw>"] += 1
        c.update(e.labels)
    return dict(sorted(c.items()))


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="generator", description=__doc__)
    d = GeneratorConfig()
    p.add_argument("--policies", type=int, default=d.policies)
    p.add_argument("--seed", type=int, default=d.seed)
    p.add_argument("--horizon-days", type=int, default=d.horizon_days)
    p.add_argument("--fraud-rate", type=float, default=d.fraud_rate)
    p.add_argument("--duplicate-rate", type=float, default=d.duplicate_rate)
    p.add_argument("--late-rate", type=float, default=d.late_rate)
    p.add_argument("--late-mean-minutes", type=float, default=d.late_mean_minutes)
    p.add_argument("--malformed-rate", type=float, default=d.malformed_rate)
    p.add_argument("--sink", choices=["jsonl", "kafka"], default="jsonl")
    p.add_argument("--out", type=Path, default=Path("data/sample/events.jsonl"))
    p.add_argument("--labels-out", type=Path, default=Path("data/sample/labels.jsonl"))
    p.add_argument("--summary-out", type=Path, default=Path("data/sample/summary.json"))
    p.add_argument("--bootstrap-servers", default=None, help="default: $KAFKA_BOOTSTRAP")
    p.add_argument("--schema-registry", default=None, help="default: $SCHEMA_REGISTRY_URL")
    p.add_argument(
        "--auto-register",
        action=argparse.BooleanOptionalAction,
        default=os.environ.get("SCHEMA_AUTO_REGISTER", "true") != "false",
        help="register the schema on first use (local); AWS: schema owned by Terraform",
    )
    p.add_argument("--topic", default="insurance.events.raw")
    p.add_argument("--rate", type=float, default=0, help="events/s, 0 = as fast as possible")
    return p.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> dict[str, int]:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    a = parse_args(argv)
    cfg = GeneratorConfig(
        policies=a.policies,
        seed=a.seed,
        horizon_days=a.horizon_days,
        fraud_rate=a.fraud_rate,
        duplicate_rate=a.duplicate_rate,
        late_rate=a.late_rate,
        late_mean_minutes=a.late_mean_minutes,
        malformed_rate=a.malformed_rate,
    )
    emissions = build_emissions(cfg)
    sink: Sink = (
        KafkaSink.from_config(
            a.topic,
            KafkaSettings.from_env().with_bootstrap(a.bootstrap_servers),
            RegistrySettings.from_env().with_url(a.schema_registry),
            auto_register=a.auto_register,
        )
        if a.sink == "kafka"
        else JsonlSink(a.out)
    )
    interval = 1 / a.rate if a.rate > 0 else 0.0
    try:
        for e in emissions:
            sink.send(e)
            if interval:
                time.sleep(interval)
    finally:
        sink.close()
    write_labels(emissions, a.labels_out)
    summary = summarize(emissions)
    a.summary_out.parent.mkdir(parents=True, exist_ok=True)
    a.summary_out.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    logging.info("done: %s", json.dumps(summary))
    return summary
