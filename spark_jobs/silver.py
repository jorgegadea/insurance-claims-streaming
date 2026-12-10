"""Bronze -> Silver: typed, deduplicated, and order-independent upserts.

Structured Streaming's foreachBatch is at-least-once: after a failure the same micro-batch
can be replayed. Every write here is therefore an idempotent MERGE:
- silver.events: insert-only on event_id (replay = no-op)
- silver.claims: current state per claim, merged with *commutative* rules (earliest open,
  latest status by event_time, ...). The result does not depend on batch boundaries or on
  arrival order, so late events and replays converge to the same row.
- silver.alerts: insert-only on alert_id
"""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from spark_jobs import schemas

MONEY = "decimal(12,2)"
LINEAGE = ("_kafka_partition", "_kafka_offset", "_ingested_at")


def _ts(c: str) -> Column:
    return F.to_timestamp(F.col(c))


def parse_validated(bronze: DataFrame) -> DataFrame:
    p = F.from_json(F.col("value"), schemas.VALIDATED)
    return (
        bronze.select(p.alias("p"), *LINEAGE)
        .where(F.col("p.event_id").isNotNull())
        .select(
            "p.event_id",
            "p.event_type",
            _ts("p.event_time").alias("event_time"),
            "p.policy_id",
            "p.product",
            "p.province",
            F.col("p.coverage_limit").cast(MONEY).alias("coverage_limit"),
            F.col("p.annual_premium").cast(MONEY).alias("annual_premium"),
            F.to_date("p.start_date").alias("start_date"),
            F.to_date("p.end_date").alias("end_date"),
            "p.claim_id",
            F.col("p.amount").cast(MONEY).alias("amount"),
            "p.cause",
            "p.decision",
            "p.failed_rules",
            F.transform("p.failed_rules", lambda r: r["rule_id"]).alias("failed_rule_ids"),
            "p.is_late",
            F.col("p.source.partition").alias("raw_partition"),
            F.col("p.source.offset").alias("raw_offset"),
            *LINEAGE,
        )
    )


def parse_alerts(bronze: DataFrame) -> DataFrame:
    p = F.from_json(F.col("value"), schemas.ALERT)
    return (
        bronze.select(p.alias("p"), *LINEAGE)
        .where(F.col("p.alert_id").isNotNull())
        .select(
            "p.alert_id",
            "p.event_id",
            "p.event_type",
            _ts("p.event_time").alias("event_time"),
            "p.policy_id",
            "p.claim_id",
            F.col("p.amount").cast(MONEY).alias("amount"),
            "p.decision",
            "p.max_severity",
            "p.failed_rules",
            "p.is_late",
            *LINEAGE,
        )
    )


def parse_dlq(bronze: DataFrame) -> DataFrame:
    p = F.from_json(F.col("value"), schemas.DLQ)
    return bronze.select(p.alias("p"), "kafka_timestamp").select(
        "p.stage",
        "p.reason",
        "p.event_id",
        "p.key",
        F.col("p.source.partition").alias("raw_partition"),
        F.col("p.source.offset").alias("raw_offset"),
        F.col("kafka_timestamp").alias("dlq_time"),
    )


def claim_updates(events: DataFrame) -> DataFrame:
    """Collapse a set of claim events into one partial state row per claim_id."""
    et = F.col("event_type")
    is_open = et == "claim_opened"
    is_paid = et == "claim_paid"
    is_closed = et.isin("claim_paid", "claim_rejected")
    has_amount = F.col("amount").isNotNull()

    def time_if(cond: Column) -> Column:
        return F.when(cond, F.col("event_time"))

    status = F.when(is_paid, "paid").when(et == "claim_rejected", "rejected").otherwise("open")
    return (
        events.where(F.col("claim_id").isNotNull())
        .groupBy("claim_id")
        .agg(
            F.first("policy_id", ignorenulls=True).alias("policy_id"),
            F.min(time_if(is_open)).alias("opened_at"),
            F.max_by(F.col("cause"), time_if(is_open)).alias("cause"),
            F.max_by(F.col("amount"), time_if(is_open)).alias("opened_amount"),
            F.max_by(F.col("decision"), time_if(is_open)).alias("open_decision"),
            F.max_by(F.col("failed_rule_ids"), time_if(is_open)).alias("open_failed_rules"),
            F.max("event_time").alias("last_event_time"),
            F.max_by(status, F.col("event_time")).alias("status"),
            F.max(time_if(has_amount)).alias("amount_at"),
            F.max_by(F.col("amount"), time_if(has_amount)).alias("current_amount"),
            F.max_by(F.col("amount"), time_if(is_paid)).alias("paid_amount"),
            F.max(time_if(is_closed)).alias("closed_at"),
        )
    )


_OPEN_FIELDS = ("opened_at", "cause", "opened_amount", "open_decision", "open_failed_rules")
_EARLIER_OPEN = "s.opened_at IS NOT NULL AND (t.opened_at IS NULL OR s.opened_at < t.opened_at)"
_NEWER = "s.last_event_time > t.last_event_time"
_NEWER_AMOUNT = "s.amount_at IS NOT NULL AND (t.amount_at IS NULL OR s.amount_at > t.amount_at)"

CLAIM_MERGE_SET = {
    "policy_id": "coalesce(t.policy_id, s.policy_id)",
    **{f: f"CASE WHEN {_EARLIER_OPEN} THEN s.{f} ELSE t.{f} END" for f in _OPEN_FIELDS},
    "last_event_time": f"CASE WHEN {_NEWER} THEN s.last_event_time ELSE t.last_event_time END",
    "status": f"CASE WHEN {_NEWER} THEN s.status ELSE t.status END",
    "amount_at": f"CASE WHEN {_NEWER_AMOUNT} THEN s.amount_at ELSE t.amount_at END",
    "current_amount": f"CASE WHEN {_NEWER_AMOUNT} THEN s.current_amount ELSE t.current_amount END",
    "paid_amount": "coalesce(s.paid_amount, t.paid_amount)",
    "closed_at": "greatest(t.closed_at, s.closed_at)",  # greatest() skips nulls
}


def ensure_table(spark: SparkSession, df: DataFrame, path: str) -> None:
    if not DeltaTable.isDeltaTable(spark, path):
        df.limit(0).write.format("delta").mode("ignore").save(path)


def merge_insert_only(spark: SparkSession, batch: DataFrame, path: str, key: str) -> None:
    batch = batch.dropDuplicates([key])
    ensure_table(spark, batch, path)
    (
        DeltaTable.forPath(spark, path)
        .alias("t")
        .merge(batch.alias("s"), f"t.{key} = s.{key}")
        .whenNotMatchedInsertAll()
        .execute()
    )


def merge_claims(spark: SparkSession, events: DataFrame, path: str) -> None:
    updates = claim_updates(events)
    ensure_table(spark, updates, path)
    (
        DeltaTable.forPath(spark, path)
        .alias("t")
        .merge(updates.alias("s"), "t.claim_id = s.claim_id")
        .whenMatchedUpdate(set=CLAIM_MERGE_SET)
        .whenNotMatchedInsertAll()
        .execute()
    )


def upsert_validated(spark: SparkSession, bronze_batch: DataFrame, events_path: str,
                     claims_path: str) -> None:  # fmt: skip
    """foreachBatch body for bronze.validated (replay-safe)."""
    events = parse_validated(bronze_batch).dropDuplicates(["event_id"]).persist()
    try:
        merge_insert_only(spark, events, events_path, "event_id")
        merge_claims(spark, events, claims_path)
    finally:
        events.unpersist()
