"""Lake checks: consistency between layers and against the generator's ground truth.

Also proves idempotency on real data: re-merging the whole Bronze into Silver must not
change Silver (what a foreachBatch replay after a crash would do).
"""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark_jobs.gold import UNKNOWN_SK
from spark_jobs.session import Lake
from spark_jobs.silver import parse_validated, upsert_validated


class Checks:
    def __init__(self) -> None:
        self.results: list[tuple[bool, str, str]] = []

    def check(self, name: str, ok: bool, detail: Any = "") -> None:
        self.results.append((ok, name, str(detail)))

    def report(self) -> int:
        for ok, name, detail in self.results:
            print(f"  [{'ok' if ok else 'FAIL'}] {name}{': ' + detail if detail else ''}")
        failed = sum(1 for ok, _, _ in self.results if not ok)
        print("OK" if not failed else f"{failed} check(s) failed")
        return 1 if failed else 0


def run_checks(spark: SparkSession, lake: Lake, labels_path: Path | None) -> int:
    def load(layer: str, t: str) -> DataFrame:
        return spark.read.format("delta").load(lake.path(layer, t))

    c = Checks()
    bronze_v = parse_validated(load("bronze", "validated"))
    events, claims, alerts = (
        load("silver", "events"),
        load("silver", "claims"),
        load("silver", "alerts"),
    )
    fact, dpol = load("gold", "fact_claim"), load("gold", "dim_policy")

    n_bronze, n_bronze_ids = bronze_v.count(), bronze_v.select("event_id").distinct().count()
    n_events = events.count()
    c.check(
        "bronze has no duplicates (Flink exactly-once + read_committed)",
        n_bronze == n_bronze_ids,
        f"{n_bronze} rows / {n_bronze_ids} ids",
    )
    c.check("silver.events = distinct bronze events", n_events == n_bronze_ids, n_events)
    c.check(
        "silver.events unique event_id", events.select("event_id").distinct().count() == n_events
    )

    n_claims = claims.count()
    claim_ids = events.where("claim_id IS NOT NULL").select("claim_id").distinct().count()
    c.check("silver.claims = one row per claim", n_claims == claim_ids, n_claims)
    closed_open = claims.where("status <> 'open' AND closed_at IS NULL").count()
    c.check("closed claims have closed_at", closed_open == 0, closed_open)

    # idempotency on real data: replay the whole bronze through the Silver MERGEs
    before = (n_events, n_claims, _fingerprint(claims))
    upsert_validated(
        spark,
        load("bronze", "validated"),
        lake.path("silver", "events"),
        lake.path("silver", "claims"),
    )
    after = (
        load("silver", "events").count(),
        load("silver", "claims").count(),
        _fingerprint(load("silver", "claims")),
    )
    c.check("replaying all bronze into silver changes nothing", before == after)

    c.check("gold.fact_claim = silver.claims", fact.count() == n_claims, fact.count())
    c.check(
        "fact_claim has no null keys",
        fact.where(
            "policy_sk IS NULL OR opened_date_key IS NULL OR closed_date_key IS NULL"
        ).count()
        == 0,
    )
    current = (
        dpol.where(f"policy_sk <> {UNKNOWN_SK}")
        .groupBy("policy_id")
        .agg(F.sum(F.col("is_current").cast("int")).alias("n"))
    )
    c.check(
        "dim_policy: exactly one current version per policy", current.where("n <> 1").count() == 0
    )
    c.check(
        "dim_policy: versions = policy events",
        dpol.where(f"policy_sk <> {UNKNOWN_SK}").count()
        == events.where("event_type LIKE 'policy_%'").count(),
    )

    c.check(
        "silver.alerts unique",
        alerts.select("alert_id").distinct().count() == alerts.count(),
        alerts.count(),
    )
    flagged_events = events.where("decision <> 'accept'").count()
    c.check(
        "every non-accepted event has an alert",
        flagged_events == alerts.count(),
        f"{flagged_events} flagged / {alerts.count()} alerts",
    )

    if labels_path is not None and labels_path.exists():
        _ground_truth(c, spark, events, fact, labels_path)
    return c.report()


def _fingerprint(df: DataFrame) -> int:
    """Order-independent content hash. decimal sum: Spark 4 is ANSI by default, a long sum of
    64-bit hashes overflows (and raises) instead of wrapping."""
    row = df.select(F.sum(F.xxhash64(*df.columns).cast("decimal(38,0)")).alias("h")).first()
    return int(row["h"] or 0) if row is not None else 0


def _ground_truth(c: Checks, spark: SparkSession, events: DataFrame, fact: DataFrame,
                  labels_path: Path) -> None:  # fmt: skip
    rows = [json.loads(line) for line in labels_path.read_text(encoding="utf-8").splitlines()]
    is_dup: Callable[[dict[str, Any]], bool] = lambda r: "fault:duplicate" in r["labels"]  # noqa: E731
    fraud_ids = [r["event_id"] for r in rows if r["expected_rules"] and not is_dup(r)]
    orphans = {r["policy_id"] for r in rows if "fraud:unknown_policy" in r["labels"]}

    fraud = events.where(F.col("event_id").isin(fraud_ids))
    n_fraud, missed = fraud.count(), fraud.where("decision = 'accept'").count()
    c.check(
        "ground truth: injected fraud reaches silver flagged",
        missed == 0 and n_fraud > 0,
        f"{n_fraud - missed}/{n_fraud}",
    )
    unknown = {
        r.policy_id for r in fact.where(f"policy_sk = {UNKNOWN_SK}").select("policy_id").collect()
    }
    c.check(
        "ground truth: unknown-member claims = orphan claims",
        unknown <= orphans and bool(unknown),
        f"{len(unknown)} policies",
    )
