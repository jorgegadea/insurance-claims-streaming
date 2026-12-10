"""PyFlink job: raw Kafka bytes -> parse/DLQ -> dedup -> event-time ordered rules -> Kafka.

    raw (Kafka SQL source, value.format=raw, + partition/offset/timestamp metadata)
        per-partition watermarks in the source: Kafka timestamp (= event_time, producer
        contract) minus the out-of-orderness bound, with idleness
      -> Parse            ProcessFunction      main: Envelope | side: dlq
      -> Dedup            keyed by event_id    ValueState + TTL, drops resends/replays
      -> EvaluateRules    keyed by policy_id   PolicyState + event-time timers
                                               main: validated | side: alerts, late
      -> KafkaSinks       EXACTLY_ONCE (transactions committed on checkpoint)

All business logic lives in flink_jobs.core (pure Python, unit-tested); this file is wiring.
Run: flink run -py flink_jobs/claims_job.py [--help]
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from typing import Any

from pyflink.common import Duration, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.time import Time
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import (
    CheckpointingMode,
    DataStream,
    KeyedProcessFunction,
    MapFunction,
    OutputTag,
    ProcessFunction,
    RuntimeContext,
    StreamExecutionEnvironment,
)
from pyflink.datastream.connectors.base import DeliveryGuarantee
from pyflink.datastream.connectors.kafka import KafkaRecordSerializationSchema, KafkaSink
from pyflink.datastream.state import StateTtlConfig, ValueStateDescriptor
from pyflink.table import StreamTableEnvironment

from clients.kafka import AUTH_MODES, java_properties, parse_kv
from clients.registry import RegistrySettings
from flink_jobs.core.decoder import DECODE_REASONS, AvroDecoder, DecodeError
from flink_jobs.core.envelope import Envelope, SourcePosition, parse
from flink_jobs.core.processor import Kind, Output, PolicyProcessor
from flink_jobs.core.runtime_config import msf_argv, sql_kafka_properties
from flink_jobs.core.serialize import dlq_payload, to_json
from flink_jobs.core.state import PolicyState
from rules_engine.engine import RulesEngine
from rules_engine.mapping import VALIDATION_REASONS, InvalidEventError
from rules_engine.models import Decision
from rules_engine.registry import DEFAULT_CONFIG, load_rules

log = logging.getLogger(__name__)

DLQ_TAG = OutputTag("dlq", Types.STRING())
ALERTS_TAG = OutputTag("alerts", Types.STRING())
LATE_TAG = OutputTag("late", Types.STRING())
NO_WATERMARK = -(2**63)  # Long.MIN_VALUE before the first watermark

# Row produced by the source: (key, value, partition, offset[, kafka_ts]); Parse reads 0..3
RAW_ROW_TYPE = Types.ROW_NAMED(
    ["k", "v", "kafka_partition", "kafka_offset"],
    [Types.STRING(), Types.PRIMITIVE_ARRAY(Types.BYTE()), Types.INT(), Types.LONG()],
)

DecoderFactory = Callable[[], AvroDecoder]


def metric_group(runtime_context: RuntimeContext, scope: str | None) -> Any:
    """Root group for our metrics. On Managed Flink only metrics under the `KinesisAnalytics`
    group reach CloudWatch (its key/value subgroups become dimensions); locally the plain
    group keeps the Prometheus names the dashboards and alerts use."""
    group = runtime_context.get_metrics_group()
    return group.add_group(scope) if scope else group


# --------------------------------------------------------------------------- functions
class Parse(ProcessFunction):  # type: ignore[misc]
    def __init__(self, decoder_factory: DecoderFactory, metrics_scope: str | None = None) -> None:
        self._factory = decoder_factory
        self._scope = metrics_scope

    def open(self, runtime_context: RuntimeContext) -> None:
        self._decoder = self._factory()
        metrics = metric_group(runtime_context, self._scope)
        self._ok = metrics.counter("parsed_records")
        self._dlq_total = metrics.counter("dlq_records_total")  # unlabelled: CloudWatch alarm
        # one series per (stage, reason): a spike in one code points at one producer bug.
        # Note: PyFlink exports a Python counter only after its first inc(), so dashboards
        # and alert rules use `or vector(0)` rather than relying on zero-valued series.
        self._dlq = {
            (stage, reason): metrics.add_group("dlq_stage", stage)
            .add_group("dlq_reason", reason)
            .counter("dlq_records")
            for stage, reasons in (
                ("deserialize", DECODE_REASONS),
                ("validate", VALIDATION_REASONS),
            )
            for reason in (*reasons, "other")
        }

    def _dlq_inc(self, stage: str, reason: str) -> None:
        self._dlq_total.inc()
        self._dlq.get((stage, reason), self._dlq[(stage, "other")]).inc()

    def process_element(self, row: Any, ctx: ProcessFunction.Context) -> Iterable[Any]:
        raw = bytes(row[1]) if row[1] is not None else None
        src = SourcePosition(key=row[0], partition=row[2], offset=row[3])
        try:
            env = parse(raw, self._decoder, src)
        except DecodeError as exc:
            self._dlq_inc("deserialize", exc.reason)
            yield DLQ_TAG, to_json(dlq_payload(raw, src, "deserialize", exc.reason, exc.detail))
            return
        except InvalidEventError as exc:
            self._dlq_inc("validate", exc.reason)
            yield (
                DLQ_TAG,
                to_json(dlq_payload(raw, src, "validate", exc.reason, str(exc), exc.event_id)),
            )
            return
        self._ok.inc()
        yield env


class EventTimeAssigner(TimestampAssigner):  # type: ignore[misc]
    def extract_timestamp(self, value: Envelope, record_timestamp: int) -> int:
        return value.event_time_ms


class Dedup(KeyedProcessFunction):  # type: ignore[misc]
    """Keyed by event_id. TTL is processing time: it bounds state, it is not a business window.
    Must exceed the longest resend/replay delay we accept (generator replays up to 48h)."""

    def __init__(self, ttl_hours: int, metrics_scope: str | None = None) -> None:
        self._ttl_hours = ttl_hours
        self._scope = metrics_scope

    def open(self, runtime_context: RuntimeContext) -> None:
        ttl = (
            StateTtlConfig.new_builder(Time.hours(self._ttl_hours))
            .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite)
            .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
            .build()
        )
        desc = ValueStateDescriptor("seen", Types.BOOLEAN())
        desc.enable_time_to_live(ttl)
        self._seen = runtime_context.get_state(desc)
        self._dups = metric_group(runtime_context, self._scope).counter("duplicates_dropped")

    def process_element(self, env: Envelope, ctx: KeyedProcessFunction.Context) -> Iterable[Any]:
        if self._seen.value():
            self._dups.inc()
            return
        self._seen.update(True)
        yield env


class EvaluateRules(KeyedProcessFunction):  # type: ignore[misc]
    """Keyed by policy_id. Thin adapter over PolicyProcessor + Flink state and timers."""

    def __init__(self, rules_path: str) -> None:
        self._rules_path = rules_path

    def open(self, runtime_context: RuntimeContext) -> None:
        # fail fast: a bad rules.yaml stops the job at startup, not mid-stream
        self._proc = PolicyProcessor(RulesEngine(load_rules(self._rules_path)))
        self._state = runtime_context.get_state(
            ValueStateDescriptor("policy_state", Types.PICKLED_BYTE_ARRAY())
        )
        # No metrics here: most outputs are emitted from on_timer, and PyFlink (1.20) does not
        # report Python metrics updated inside timer callbacks. Counting happens in the
        # chained MetricsTap operators on the output streams instead (see build_pipeline).

    def process_element(self, env: Envelope, ctx: KeyedProcessFunction.Context) -> Iterable[Any]:
        st: PolicyState = self._state.value() or PolicyState()
        wm = ctx.timer_service().current_watermark()
        result = self._proc.on_event(st, env, None if wm == NO_WATERMARK else wm)
        if result.timer_ms is not None:
            ctx.timer_service().register_event_time_timer(result.timer_ms)
        self._state.update(st)
        yield from self._emit(result.outputs)

    def on_timer(self, timestamp: int, ctx: KeyedProcessFunction.OnTimerContext) -> Iterable[Any]:
        st: PolicyState | None = self._state.value()
        if st is None:
            return
        result = self._proc.on_watermark(st, timestamp)
        self._state.update(st)
        yield from self._emit(result.outputs)

    def _emit(self, outputs: Sequence[Output]) -> Iterable[Any]:
        for o in outputs:
            payload = to_json(o.payload)
            if o.kind is Kind.VALIDATED:
                yield payload
            elif o.kind is Kind.ALERT:
                yield ALERTS_TAG, payload
            else:
                yield LATE_TAG, payload


class MetricsTap(MapFunction):  # type: ignore[misc]
    """Pass-through on an output stream that counts records by a JSON field.

    `labels` are the expected values; anything else is counted as "other" (a new rule or
    decision that the dashboards don't know yet). Rule hits count every failed rule of an
    alert. Exported series appear after their first increment (PyFlink behaviour).
    """

    def __init__(self, metric: str, label: str, field: str, labels: Sequence[str],
                 metrics_scope: str | None = None) -> None:  # fmt: skip
        self._metric, self._label, self._field, self._labels = metric, label, field, labels
        self._scope = metrics_scope

    def open(self, runtime_context: RuntimeContext) -> None:
        group = metric_group(runtime_context, self._scope)
        self._total = group.counter(f"{self._metric}_total")
        self._by = {
            v: group.add_group(self._label, v).counter(self._metric)
            for v in (*self._labels, "other")
        }

    def map(self, value: str) -> str:
        self._total.inc()
        record = json.loads(value)
        if self._field == "failed_rules":
            values = [f["rule_id"] for f in record["failed_rules"]]
        else:
            values = [record.get(self._field)]
        for v in values:
            self._by.get(v, self._by["other"]).inc()
        return value


def _tap(stream: DataStream, name: str, tap: MetricsTap) -> DataStream:
    # stateless: no uid (PyFlink fuses consecutive Python operators; a uid here collides)
    return stream.map(tap, output_type=Types.STRING()).name(name)


# ---------------------------------------------------------------------------- pipeline
def watermark_strategy(out_of_orderness: Duration, idleness: Duration | None) -> WatermarkStrategy:
    """Payload-based watermarks, for sources that carry none (tests).

    ORDER MATTERS (PyFlink 1.20): with_idleness() returns a new WatermarkStrategy that drops a
    Python TimestampAssigner set before it. Events then carry no timestamp and the watermark
    stays at Long.MIN_VALUE forever: timers never fire, nothing is emitted. So the assigner
    goes last. Regression test: tests/integration/test_flink_job_local.py.
    """
    strategy = WatermarkStrategy.for_bounded_out_of_orderness(out_of_orderness)
    if idleness is not None:
        strategy = strategy.with_idleness(idleness)
    return strategy.with_timestamp_assigner(EventTimeAssigner())


@dataclass(frozen=True)
class Outputs:
    validated: DataStream
    alerts: DataStream
    late: DataStream
    dlq: DataStream


def build_pipeline(
    raw: DataStream,
    decoder_factory: DecoderFactory,
    rules_path: str = str(DEFAULT_CONFIG),
    assign_watermarks: WatermarkStrategy | None = None,
    dedup_ttl_hours: int = 7 * 24,
    metrics_scope: str | None = None,
) -> Outputs:
    """Source/sink agnostic: production wires Kafka, tests wire from_collection.

    Watermarks: in production they come from the Kafka source (per partition). A source
    without them (from_collection in tests) passes `assign_watermarks` to derive them from
    the payload event_time after parsing.
    """
    parsed = raw.process(Parse(decoder_factory, metrics_scope)).name("parse").uid("parse")
    events = parsed
    if assign_watermarks is not None:
        events = parsed.assign_timestamps_and_watermarks(assign_watermarks).name("watermarks")
    deduped = (
        events.key_by(lambda e: e.event.event_id, key_type=Types.STRING())
        .process(Dedup(dedup_ttl_hours, metrics_scope))
        .name("dedup")
        .uid("dedup")
    )
    evaluated = (
        deduped.key_by(lambda e: e.event.policy_id, key_type=Types.STRING())
        .process(EvaluateRules(rules_path), output_type=Types.STRING())
        .name("rules")
        .uid("rules")
    )
    rule_ids = [r.rule_id for r in load_rules(rules_path)]
    decisions = [d.value for d in Decision]
    sc = metrics_scope
    return Outputs(
        validated=_tap(evaluated, "metrics-decisions",
                       MetricsTap("decisions", "decision", "decision", decisions, sc)),
        alerts=_tap(evaluated.get_side_output(ALERTS_TAG), "metrics-rule-hits",
                    MetricsTap("rule_hits", "rule_id", "failed_rules", rule_ids, sc)),
        late=_tap(evaluated.get_side_output(LATE_TAG), "metrics-late",
                  MetricsTap("late_events", "event_type", "event_type", [], sc)),
        dlq=parsed.get_side_output(DLQ_TAG),
    )  # fmt: skip


# ------------------------------------------------------------------------- production
def kafka_source(env: StreamExecutionEnvironment, a: argparse.Namespace) -> DataStream:
    """SQL Kafka connector with value.format=raw: we get the bytes untouched (so poison
    messages reach our DLQ instead of failing the source) plus partition/offset lineage.

    The WATERMARK on the Kafka timestamp is pushed into the source and generated PER
    PARTITION. Assigning watermarks after decoding (first version) merges partitions read by
    the same subtask: on catch-up after a failure, a partition that is ahead pushes the
    watermark past events still queued in the others, and they all arrive "late".
    """
    t_env = StreamTableEnvironment.create(env)
    if a.source_idle_timeout_s > 0:
        t_env.get_config().set("table.exec.source.idle-timeout", f"{a.source_idle_timeout_s} s")
    t_env.execute_sql(f"""
        CREATE TABLE raw_events (
            k STRING,
            v BYTES,
            kafka_partition INT METADATA FROM 'partition' VIRTUAL,
            kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL,
            kafka_ts TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL,
            WATERMARK FOR kafka_ts AS kafka_ts - INTERVAL '{a.out_of_orderness_minutes}' MINUTE
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{a.raw_topic}',
            'properties.bootstrap.servers' = '{a.bootstrap_servers}',
            'properties.group.id' = '{a.group_id}',
            'scan.startup.mode' = 'group-offsets',
            'properties.auto.offset.reset' = 'earliest',
            'key.format' = 'raw',
            'key.fields' = 'k',
            'value.format' = 'raw',
            'value.fields-include' = 'EXCEPT_KEY'{sql_kafka_properties(kafka_properties(a))}
        )
    """)
    # kafka_ts (rowtime) is kept so to_data_stream carries timestamps + watermarks
    table = t_env.sql_query("SELECT k, v, kafka_partition, kafka_offset, kafka_ts FROM raw_events")
    return t_env.to_data_stream(table)


def kafka_properties(a: argparse.Namespace) -> dict[str, str]:
    """Auth (plaintext locally, MSK IAM on AWS) + --kafka-property overrides."""
    return java_properties(a.kafka_auth, parse_kv(a.kafka_property))


def kafka_sink(a: argparse.Namespace, topic: str, name: str) -> KafkaSink:
    exactly_once = a.delivery_guarantee == "exactly-once"
    builder = (
        KafkaSink.builder()
        .set_bootstrap_servers(a.bootstrap_servers)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(topic)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(
            DeliveryGuarantee.EXACTLY_ONCE if exactly_once else DeliveryGuarantee.AT_LEAST_ONCE
        )
        .set_transactional_id_prefix(f"{a.group_id}-{name}")
        # must be <= broker transaction.max.timeout (Kafka/Redpanda default 15 min)
        .set_property("transaction.timeout.ms", "600000")
    )
    for key, value in kafka_properties(a).items():
        builder = builder.set_property(key, value)
    return builder.build()


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    e = os.environ.get
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bootstrap-servers", default=e("KAFKA_BOOTSTRAP", "redpanda:9092"))
    p.add_argument("--schema-registry", default=e("SCHEMA_REGISTRY_URL", "http://redpanda:8081"))
    p.add_argument("--group-id", default="claims-rules")
    p.add_argument("--raw-topic", default="insurance.events.raw")
    p.add_argument("--validated-topic", default="insurance.events.validated")
    p.add_argument("--alerts-topic", default="insurance.alerts")
    p.add_argument("--late-topic", default="insurance.events.late")
    p.add_argument("--dlq-topic", default="insurance.events.dlq")
    p.add_argument("--rules", default=str(DEFAULT_CONFIG))
    p.add_argument("--out-of-orderness-minutes", type=int, default=60)
    p.add_argument("--checkpoint-interval-ms", type=int, default=10_000)
    p.add_argument("--source-idle-timeout-s", type=int, default=30, help="0 = disabled")
    # AWS (Managed Flink + MSK Serverless + Glue Schema Registry); defaults = local stack
    p.add_argument("--kafka-auth", choices=AUTH_MODES, default=e("KAFKA_AUTH", "plaintext"))
    p.add_argument(
        "--kafka-property",
        action="append",
        default=[],
        metavar="K=V",
        help="extra Kafka client property for source and sinks (repeatable)",
    )
    p.add_argument("--registry-kind", choices=["confluent", "glue"], default="confluent")
    p.add_argument("--glue-registry", default="insurance-claims")
    p.add_argument("--aws-region", default=e("AWS_REGION"))
    p.add_argument(
        "--delivery-guarantee",
        choices=["exactly-once", "at-least-once"],
        default="exactly-once",
        help="at-least-once is safe downstream: dedup + MERGE on event_id",
    )
    p.add_argument(
        "--metrics-scope",
        default=None,
        help="root metric group; 'KinesisAnalytics' on Managed Flink",
    )
    return p.parse_args(argv)  # fmt: skip


def main(argv: Sequence[str] | None = None) -> None:
    if argv is None:
        argv = msf_argv()  # Managed Flink: runtime properties instead of a command line
    a = parse_args(argv)
    env = StreamExecutionEnvironment.get_execution_environment()
    # On Managed Flink checkpointing is owned by the service configuration (Terraform)
    env.enable_checkpointing(a.checkpoint_interval_ms, CheckpointingMode.EXACTLY_ONCE)

    settings, reader = _registry_settings(a), _reader_schema()

    def decoder_factory() -> AvroDecoder:  # runs in the Python worker, after unpickling
        registry = settings.build()
        return AvroDecoder(registry.fetch, reader, registry.wire)

    outputs = build_pipeline(
        kafka_source(env, a),
        decoder_factory=decoder_factory,
        rules_path=a.rules,
        metrics_scope=a.metrics_scope,
    )
    for stream, topic, name in (
        (outputs.validated, a.validated_topic, "validated"),
        (outputs.alerts, a.alerts_topic, "alerts"),
        (outputs.late, a.late_topic, "late"),
        (outputs.dlq, a.dlq_topic, "dlq"),
    ):
        stream.sink_to(kafka_sink(a, topic, name)).name(f"sink-{name}").uid(f"sink-{name}")
    env.execute("insurance-claims-rules")


def _registry_settings(a: argparse.Namespace) -> RegistrySettings:
    return RegistrySettings(a.registry_kind, a.schema_registry, a.glue_registry, a.aws_region)


def _reader_schema() -> str:
    from clients.schema import load_schema_str

    return load_schema_str()


if __name__ == "__main__":
    main()
