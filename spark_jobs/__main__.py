"""python -m spark_jobs {bronze,silver,gold,all,check,dq,sql}[,...] [options]

all      bronze (Kafka -> Delta) -> silver (MERGE) -> gold (rebuild), availableNow
check    layer consistency + idempotency replay + ground truth
dq       data quality suite (config/quality.yaml), results appended to quality/results
sql      run a query; every table is registered as a view (bronze_*, silver_*, gold_*)
all,dq   commands chain in one Spark session (the EMR Serverless job run)
--interval 30s on bronze/silver = continuous micro-batches instead of availableNow
"""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Sequence
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession

from clients.kafka import AUTH_MODES, java_properties, parse_kv
from spark_jobs.check import run_checks
from spark_jobs.gold import build_gold
from spark_jobs.quality import load_suite, report, run_suite, store_results
from spark_jobs.session import Lake, build_spark
from spark_jobs.silver import parse_dlq
from spark_jobs.streams import await_all, bronze_query, silver_queries


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        prog="spark_jobs", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("command", type=_commands, help=f"one of {COMMANDS}; chain with commas: all,dq")
    p.add_argument("query", nargs="?", help="SQL for the `sql` command")
    p.add_argument("--lake", default=os.environ.get("LAKE_ROOT", "/lake"))
    p.add_argument(
        "--bootstrap-servers", default=os.environ.get("KAFKA_BOOTSTRAP", "redpanda:9092")
    )
    p.add_argument(
        "--kafka-auth", choices=AUTH_MODES, default=os.environ.get("KAFKA_AUTH", "plaintext")
    )
    p.add_argument("--kafka-property", action="append", default=[], metavar="K=V")
    p.add_argument("--interval", default=None, help="e.g. 30s; default: availableNow")
    p.add_argument("--labels", type=Path, default=None, help="ground truth for `check`")
    p.add_argument("--limit", type=int, default=50)
    p.add_argument(
        "--suite", type=Path, default=None, help="data quality suite (default: packaged)"
    )
    a = p.parse_args(argv)

    lake = Lake(a.lake)
    commands: list[str] = a.command
    spark = build_spark(f"insurance-claims-{'-'.join(commands)}")
    try:
        for command in commands:  # one session for the chain (EMR: one job run)
            rc = _run(spark, lake, argparse.Namespace(**{**vars(a), "command": command}))
            if rc:
                return rc
        return 0
    finally:
        spark.stop()


COMMANDS = ("bronze", "silver", "gold", "all", "check", "dq", "sql")


def _commands(value: str) -> list[str]:
    commands = [c.strip() for c in value.split(",") if c.strip()]
    bad = [c for c in commands if c not in COMMANDS]
    if not commands or bad:
        raise argparse.ArgumentTypeError(f"invalid command(s) {bad or value!r}; use {COMMANDS}")
    return commands


def _run(spark: SparkSession, lake: Lake, a: argparse.Namespace) -> int:
    kafka = java_properties(a.kafka_auth, parse_kv(a.kafka_property))
    if a.command in ("bronze", "all"):
        await_all(
            [
                bronze_query(spark, lake, a.bootstrap_servers, name, topic, a.interval, kafka)
                for name, topic in Lake.BRONZE_TOPICS.items()
            ]
        )
        print("bronze: done")
    if a.command in ("silver", "all"):
        await_all(silver_queries(spark, lake, a.interval))
        print("silver: done")
    if a.command in ("gold", "all"):
        _gold(spark, lake)
        print("gold: done")
    if a.command == "check":
        return run_checks(spark, lake, a.labels)
    if a.command == "dq":
        checks = load_suite(a.suite)  # fail fast on a bad suite, before touching data
        _register_views(spark, lake)
        results = run_suite(spark, checks)
        run_id = store_results(spark, results, lake.path("quality", "results"))
        print(f"== data quality (run {run_id}) ==")
        return report(results)
    if a.command == "sql":
        _register_views(spark, lake)
        spark.sql(a.query or "SHOW VIEWS").show(a.limit, truncate=False)
    return 0


def _gold(spark: SparkSession, lake: Lake) -> None:
    def load(layer: str, t: str) -> DataFrame:
        return spark.read.format("delta").load(lake.path(layer, t))

    tables = build_gold(
        spark,
        load("silver", "events"),
        load("silver", "claims"),
        load("silver", "alerts"),
        parse_dlq(load("bronze", "dlq")),
    )
    for name, df in tables.items():
        (
            df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(lake.path("gold", name))
        )


def _register_views(spark: SparkSession, lake: Lake) -> None:
    for view, path in lake.tables().items():
        if DeltaTable.isDeltaTable(spark, path):
            spark.read.format("delta").load(path).createOrReplaceTempView(view)


if __name__ == "__main__":
    sys.exit(main())
