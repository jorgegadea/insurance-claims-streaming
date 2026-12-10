"""SparkSession + lake layout.

Spark 4.1.1 / Delta 4.2.0: exactly what Amazon EMR emr-spark-8.1.0 ships (ADR 0004, 0006).
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import ClassVar

from pyspark import SparkConf
from pyspark.sql import SparkSession


def build_spark(app: str, master: str | None = None) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "4"))
        .config("spark.ui.showConsoleProgress", "false")
    )
    # spark-submit (EMR) sets the master; a plain `python -m spark_jobs` (dev, image) does not
    master = master or os.environ.get("SPARK_MASTER")
    if master is None and not SparkConf().contains("spark.master"):
        master = "local[2]"
    if master is not None:
        builder = builder.master(master)
    if os.environ.get("SPARK_JARS_PREINSTALLED") != "1":
        # dev/tests: resolve Delta from Maven via the pip package (the Docker image bakes jars)
        from delta import configure_spark_with_delta_pip

        builder = configure_spark_with_delta_pip(builder)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    return spark


@dataclass(frozen=True)
class Lake:
    """Path layout. Local filesystem in the demo; s3://bucket/prefix on EMR (ADR 0004)."""

    root: str

    def path(self, layer: str, table: str) -> str:
        return f"{self.root.rstrip('/')}/{layer}/{table}"

    def checkpoint(self, name: str) -> str:
        return f"{self.root.rstrip('/')}/_checkpoints/{name}"

    # bronze: one append-only table per Kafka topic
    BRONZE_TOPICS: ClassVar[dict[str, str]] = {
        "validated": "insurance.events.validated",
        "alerts": "insurance.alerts",
        "late": "insurance.events.late",
        "dlq": "insurance.events.dlq",
    }
    SILVER: ClassVar[tuple[str, ...]] = ("events", "claims", "alerts")
    GOLD: ClassVar[tuple[str, ...]] = (
        "dim_date",
        "dim_policy",
        "fact_claim",
        "agg_alerts_daily",
        "agg_claims_monthly",
        "agg_dlq_daily",
    )

    def tables(self) -> dict[str, str]:
        out = {f"bronze_{t}": self.path("bronze", t) for t in self.BRONZE_TOPICS}
        out |= {f"silver_{t}": self.path("silver", t) for t in self.SILVER}
        out |= {f"gold_{t}": self.path("gold", t) for t in self.GOLD}
        out["quality_results"] = self.path("quality", "results")
        return out
