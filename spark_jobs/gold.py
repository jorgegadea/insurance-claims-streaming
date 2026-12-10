"""Silver -> Gold: Kimball star schema for claims analytics.

Batch, full rebuild with atomic Delta overwrite: the model is small, derived, and a rebuild is
trivially idempotent. (At scale: incremental MERGE driven by Delta Change Data Feed.)

    dim_date      date_key yyyymmdd, plus -1 "not applicable"
    dim_policy    SCD2: one row per policy version (coverage upgrades), plus -1 unknown member
    fact_claim    accumulating snapshot: one row per claim, policy version AS OF opening
    agg_*         daily alerts by rule, monthly claim KPIs by product, daily DLQ by reason
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

UNKNOWN_SK = -1
NA_DATE_KEY = -1
POLICY_EVENTS = ("policy_created", "policy_updated")


def date_key(c: Column) -> Column:
    return F.coalesce(F.date_format(c, "yyyyMMdd").cast("int"), F.lit(NA_DATE_KEY))


def dim_date(spark: SparkSession, start: date, end: date) -> DataFrame:
    days = spark.sql(
        f"SELECT explode(sequence(DATE'{start.isoformat()}', DATE'{end.isoformat()}', "
        "INTERVAL 1 DAY)) AS date"
    )
    real = days.select(
        date_key(F.col("date")).alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.dayofmonth("date").alias("day"),
        F.dayofweek("date").alias("day_of_week"),
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
    )
    na = spark.createDataFrame(
        [(NA_DATE_KEY, None, None, None, None, "n/a", None, None, None)],
        "date_key int, date date, year int, quarter int, month int, month_name string, "
        "day int, day_of_week int, is_weekend boolean",
    )
    return real.unionByName(na)


def dim_policy(spark: SparkSession, events: DataFrame) -> DataFrame:
    """SCD2 from the policy event history (event time, not arrival time)."""
    w = Window.partitionBy("policy_id").orderBy("valid_from", "event_id")
    versions = (
        events.where(F.col("event_type").isin(*POLICY_EVENTS))
        .select(
            "policy_id",
            "product",
            "province",
            "coverage_limit",
            "annual_premium",
            "start_date",
            "end_date",
            "event_id",
            F.col("event_time").alias("valid_from"),
        )
        .withColumn("valid_to", F.lead("valid_from").over(w))
        .withColumn("version", F.row_number().over(w))
        .withColumn("is_current", F.col("valid_to").isNull())
        .withColumn("policy_sk", F.xxhash64("policy_id", "valid_from"))
        .drop("event_id")
    )
    unknown = spark.createDataFrame(
        [
            (
                UNKNOWN_SK,
                "UNKNOWN",
                "unknown",
                "unknown",
                None,
                None,
                None,
                None,
                None,
                None,
                0,
                True,
            )
        ],
        "policy_sk long, policy_id string, product string, province string, "
        "coverage_limit decimal(12,2), annual_premium decimal(12,2), start_date date, "
        "end_date date, valid_from timestamp, valid_to timestamp, version int, is_current boolean",
    )
    return versions.unionByName(unknown)


def fact_claim(claims: DataFrame, dim_pol: DataFrame) -> DataFrame:
    """Policy version AS OF the claim opening. Claim before the first version (early-arriving
    fact) -> first version; claim on a policy that never existed -> unknown member (-1)."""
    as_of = F.coalesce(F.col("c.opened_at"), F.col("c.last_event_time"))
    d = dim_pol.where(F.col("policy_sk") != UNKNOWN_SK).alias("d")
    first = dim_pol.where(F.col("version") == 1).select(
        F.col("policy_id").alias("f_policy_id"), F.col("policy_sk").alias("first_sk")
    )
    joined = (
        claims.alias("c")
        .join(
            d,
            (F.col("c.policy_id") == F.col("d.policy_id"))
            & (as_of >= F.col("d.valid_from"))
            & (F.col("d.valid_to").isNull() | (as_of < F.col("d.valid_to"))),
            "left",
        )
        .join(first, F.col("c.policy_id") == F.col("f_policy_id"), "left")
    )
    return joined.select(
        "c.claim_id",
        F.coalesce("d.policy_sk", "first_sk", F.lit(UNKNOWN_SK)).alias("policy_sk"),
        "c.policy_id",
        date_key(F.col("c.opened_at")).alias("opened_date_key"),
        date_key(F.col("c.closed_at")).alias("closed_date_key"),
        "c.status",
        "c.cause",
        "c.opened_amount",
        "c.current_amount",
        "c.paid_amount",
        F.datediff("c.closed_at", "c.opened_at").alias("days_to_close"),
        "c.open_decision",
        F.col("c.open_decision").isin("flag", "reject").alias("is_flagged"),
        F.col("c.open_failed_rules").alias("failed_rules"),
        "c.opened_at",
        "c.closed_at",
    )


def agg_alerts_daily(alerts: DataFrame) -> DataFrame:
    return (
        alerts.select("alert_id", "decision", "event_time", F.explode("failed_rules").alias("r"))
        .groupBy(
            date_key(F.col("event_time")).alias("date_key"),
            F.col("r.rule_id").alias("rule_id"),
            F.col("r.severity").alias("severity"),
            "decision",
        )
        .agg(F.countDistinct("alert_id").alias("n_alerts"))
    )


def agg_claims_monthly(fact: DataFrame, dim_pol: DataFrame) -> DataFrame:
    f = fact.join(dim_pol.select("policy_sk", "product"), "policy_sk", "left")
    return (
        f.where(F.col("opened_date_key") != NA_DATE_KEY)
        .groupBy((F.col("opened_date_key") / 100).cast("int").alias("year_month"), "product")
        .agg(
            F.count("*").alias("n_claims"),
            F.sum(F.when(F.col("status") == "paid", 1).otherwise(0)).alias("n_paid"),
            F.sum(F.when(F.col("status") == "rejected", 1).otherwise(0)).alias("n_rejected"),
            F.sum(F.when(F.col("status") == "open", 1).otherwise(0)).alias("n_open"),
            F.coalesce(F.sum("paid_amount"), F.lit(0)).cast("decimal(14,2)").alias("paid_total"),
            F.round(F.avg(F.col("is_flagged").cast("double")), 4).alias("flagged_rate"),
            F.round(F.avg("days_to_close"), 1).alias("avg_days_to_close"),
        )
    )


def agg_dlq_daily(dlq: DataFrame) -> DataFrame:
    return dlq.groupBy(date_key(F.col("dlq_time")).alias("date_key"), "stage", "reason").agg(
        F.count("*").alias("n_records")
    )


def build_gold(spark: SparkSession, events: DataFrame, claims: DataFrame, alerts: DataFrame,
               dlq: DataFrame) -> dict[str, DataFrame]:  # fmt: skip
    bounds = events.agg(F.min(F.to_date("event_time")), F.max(F.to_date("event_time"))).first()
    assert bounds is not None
    start, end = bounds[0] or date.today(), bounds[1] or date.today()
    dpol = dim_policy(spark, events)
    fact = fact_claim(claims, dpol)
    return {
        "dim_date": dim_date(spark, start, end),
        "dim_policy": dpol,
        "fact_claim": fact,
        "agg_alerts_daily": agg_alerts_daily(alerts),
        "agg_claims_monthly": agg_claims_monthly(fact, dpol),
        "agg_dlq_daily": agg_dlq_daily(dlq),
    }
