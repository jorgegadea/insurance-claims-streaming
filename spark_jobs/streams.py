"""Structured Streaming wiring: Kafka -> Bronze (append) -> Silver (foreachBatch MERGE).

Exactly-once into the lake:
- Kafka -> Bronze: the Delta streaming sink is idempotent per micro-batch (Spark offsets in the
  checkpoint + Delta txn id = query id/batch id), and Kafka is read with
  isolation.level=read_committed, so only checkpoint-committed Flink output is ingested.
- Bronze -> Silver: foreachBatch is at-least-once; MERGEs are replay-safe (spark_jobs.silver).

Trigger: availableNow for the demo/CI (process everything available, then stop) or a
processing-time interval for continuous mode. Same code, same checkpoints.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import DataStreamWriter, StreamingQuery

from spark_jobs.session import Lake
from spark_jobs.silver import merge_insert_only, parse_alerts, upsert_validated


def _trigger(writer: DataStreamWriter, interval: str | None) -> DataStreamWriter:
    return (
        writer.trigger(processingTime=interval) if interval else writer.trigger(availableNow=True)
    )


def bronze_query(spark: SparkSession, lake: Lake, bootstrap: str, name: str, topic: str,
                 interval: str | None,
                 kafka_properties: Mapping[str, str] | None = None) -> StreamingQuery:  # fmt: skip
    """`kafka_properties`: client auth etc. (MSK IAM on EMR), passed as kafka.<key>."""
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("kafka.isolation.level", "read_committed")
    )
    for key, value in (kafka_properties or {}).items():
        reader = reader.option(f"kafka.{key}", value)
    raw = reader.load()
    bronze = raw.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("value"),
        F.col("topic").alias("_kafka_topic"),
        F.col("partition").alias("_kafka_partition"),
        F.col("offset").alias("_kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("_ingested_at"),
        F.current_date().alias("_ingest_date"),
    )
    writer = (
        bronze.writeStream.format("delta")
        .queryName(f"bronze_{name}")
        .outputMode("append")
        .partitionBy("_ingest_date")
        .option("checkpointLocation", lake.checkpoint(f"bronze_{name}"))
    )
    return _trigger(writer, interval).start(lake.path("bronze", name))


def _foreach(spark: SparkSession, lake: Lake, source: str, name: str, interval: str | None,
             body: Callable[[DataFrame, int], Any]) -> StreamingQuery:  # fmt: skip
    writer = (
        spark.readStream.format("delta")
        .load(lake.path("bronze", source))
        .writeStream.queryName(name)
        .option("checkpointLocation", lake.checkpoint(name))
        .foreachBatch(body)
    )
    return _trigger(writer, interval).start()


def silver_queries(spark: SparkSession, lake: Lake, interval: str | None) -> list[StreamingQuery]:
    events, claims = lake.path("silver", "events"), lake.path("silver", "claims")
    alerts = lake.path("silver", "alerts")

    def validated_batch(df: DataFrame, _batch_id: int) -> None:
        upsert_validated(spark, df, events, claims)

    def alerts_batch(df: DataFrame, _batch_id: int) -> None:
        merge_insert_only(spark, parse_alerts(df), alerts, "alert_id")

    return [
        _foreach(spark, lake, "validated", "silver_events_claims", interval, validated_batch),
        _foreach(spark, lake, "alerts", "silver_alerts", interval, alerts_batch),
    ]


def await_all(queries: list[StreamingQuery]) -> None:
    for q in queries:
        q.awaitTermination()
        if q.exception() is not None:
            raise RuntimeError(f"query {q.name} failed: {q.exception()}")
