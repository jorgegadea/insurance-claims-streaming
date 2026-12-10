"""Explicit schemas of the Flink output topics (JSON). Mirror of flink_jobs/core/serialize.py.

from_json with an explicit schema (never inference): a producer-side change shows up as nulls
in a known column, caught by the lake checks, instead of silently reshaping Silver.
"""

from __future__ import annotations

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    IntegerType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
)

S = StringType()

FAILED_RULE = StructType([
    StructField("rule_id", S),
    StructField("rule_version", IntegerType()),
    StructField("severity", S),
    StructField("reason", S),
    StructField("metadata", MapType(S, S)),
])  # fmt: skip

SOURCE = StructType([StructField("partition", IntegerType()), StructField("offset", LongType())])

VALIDATED = StructType([
    StructField("event_id", S),
    StructField("event_type", S),
    StructField("event_time", S),
    StructField("policy_id", S),
    StructField("product", S),
    StructField("province", S),
    StructField("coverage_limit", S),
    StructField("annual_premium", S),
    StructField("start_date", S),
    StructField("end_date", S),
    StructField("claim_id", S),
    StructField("amount", S),
    StructField("cause", S),
    StructField("decision", S),
    StructField("failed_rules", ArrayType(FAILED_RULE)),
    StructField("is_late", BooleanType()),
    StructField("source", SOURCE),
])  # fmt: skip

ALERT = StructType([
    StructField("alert_id", S),
    StructField("event_id", S),
    StructField("event_type", S),
    StructField("event_time", S),
    StructField("policy_id", S),
    StructField("claim_id", S),
    StructField("amount", S),
    StructField("decision", S),
    StructField("max_severity", S),
    StructField("failed_rules", ArrayType(FAILED_RULE)),
    StructField("is_late", BooleanType()),
])  # fmt: skip

DLQ = StructType([
    StructField("stage", S),
    StructField("reason", S),
    StructField("detail", S),
    StructField("event_id", S),
    StructField("key", S),
    StructField("source", SOURCE),
    StructField("raw_b64", S),
])  # fmt: skip
