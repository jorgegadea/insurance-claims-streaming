"""Declarative data quality on the lake (spark_jobs/config/quality.yaml).

Every check renders to one SQL query that counts the rows violating it, so a check is
readable as SQL, cheap to add, and fails fast at load time when misconfigured. Results are
appended to a Delta table: data quality has a history, not just a log line.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from importlib import resources
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import SparkSession

DEFAULT_SUITE = Path(__file__).parent / "config" / "quality.yaml"
SEVERITIES = ("error", "warn")


class QualityConfigError(ValueError):
    pass


@dataclass(frozen=True)
class Check:
    name: str
    table: str
    severity: str
    sql: str  # returns a single integer: number of violating rows
    description: str = ""


def _render(spec: dict[str, Any]) -> tuple[str, str]:
    """(default name, violation-count SQL) for one check spec."""
    t, kind = spec["table"], spec["check"]
    if kind == "unique":
        c = spec["column"]
        return f"{t}.{c}_unique", f"SELECT count({c}) - count(DISTINCT {c}) FROM {t}"
    if kind == "not_null":
        cols = spec["columns"]
        cond = " OR ".join(f"{c} IS NULL" for c in cols)
        return f"{t}.not_null", f"SELECT count(*) FROM {t} WHERE {cond}"
    if kind == "accepted_values":
        c, values = spec["column"], spec["values"]
        quoted = ", ".join("'" + str(v).replace("'", "''") + "'" for v in values)
        return (
            f"{t}.{c}_values",
            f"SELECT count(*) FROM {t} WHERE {c} IS NOT NULL AND {c} NOT IN ({quoted})",
        )
    if kind == "range":
        c = spec["column"]
        parts = [f"{c} < {spec['min']}"] if "min" in spec else []
        parts += [f"{c} > {spec['max']}"] if "max" in spec else []
        if not parts:
            raise QualityConfigError(f"{t}.{c}: range needs min and/or max")
        return f"{t}.{c}_range", f"SELECT count(*) FROM {t} WHERE {' OR '.join(parts)}"
    if kind == "relationship":
        c, to, to_c = spec["column"], spec["to"], spec["to_column"]
        return (
            f"{t}.{c}_fk_{to}",
            f"SELECT count(*) FROM {t} a LEFT ANTI JOIN {to} b ON a.{c} = b.{to_c} "
            f"WHERE a.{c} IS NOT NULL",
        )
    if kind == "condition":
        return f"{t}.condition", f"SELECT count(*) FROM {t} WHERE {spec['violation']}"
    if kind == "sql":
        return f"{t}.sql", str(spec["sql"])
    raise QualityConfigError(f"unknown check type {kind!r}")


def _suite_text(path: str | Path | None) -> str:
    if path is not None:
        return Path(path).read_text(encoding="utf-8")
    # packaged suite via importlib.resources: also works from a zip (--py-files on EMR)
    return resources.files("spark_jobs").joinpath("config", "quality.yaml").read_text("utf-8")


def load_suite(path: str | Path | None = None) -> list[Check]:
    """`path` None = the suite shipped with the package (config/quality.yaml)."""
    config = yaml.safe_load(_suite_text(path)) or {}
    if config.get("version") != 1:
        raise QualityConfigError(f"unsupported quality suite version {config.get('version')!r}")
    checks, seen = [], set()
    for spec in config.get("checks", []):
        try:
            default_name, sql = _render(spec)
            severity = spec["severity"]
        except KeyError as exc:
            raise QualityConfigError(f"check {spec!r} missing {exc}") from exc
        if severity not in SEVERITIES:
            raise QualityConfigError(f"check {spec!r}: severity must be one of {SEVERITIES}")
        name = spec.get("name", default_name)
        if name in seen:
            raise QualityConfigError(f"duplicate check name {name}")
        seen.add(name)
        checks.append(Check(name, spec["table"], severity, sql, spec.get("description", "")))
    return checks


@dataclass(frozen=True)
class Result:
    check: Check
    violations: int
    rows: int

    @property
    def status(self) -> str:
        if self.violations == 0:
            return "pass"
        return "fail" if self.check.severity == "error" else "warn"


def run_suite(spark: SparkSession, checks: list[Check]) -> list[Result]:
    """Tables must be registered as temp views (bronze_*, silver_*, gold_*)."""
    rows: dict[str, int] = {}
    results = []
    for c in checks:
        if c.table not in rows:
            rows[c.table] = spark.table(c.table).count()
        row = spark.sql(c.sql).first()
        violations = int(row[0] or 0) if row is not None else 0
        results.append(Result(c, violations, rows[c.table]))
    return results


def store_results(spark: SparkSession, results: list[Result], path: str) -> str:
    run_id, ts = str(uuid.uuid4()), datetime.now(UTC)
    data = [(run_id, ts, r.check.name, r.check.table, r.check.severity, r.status, r.violations,
             r.rows) for r in results]  # fmt: skip
    df = spark.createDataFrame(
        data,
        "run_id string, run_ts timestamp, check string, table string, severity string, "
        "status string, violations long, rows long",
    )
    df.write.format("delta").mode("append").save(path)
    return run_id


def report(results: list[Result]) -> int:
    width = max(len(r.check.name) for r in results)
    for r in results:
        mark = {"pass": "ok", "warn": "WARN", "fail": "FAIL"}[r.status]
        extra = f"  {r.violations}/{r.rows} rows" if r.violations else ""
        print(f"  [{mark:>4}] {r.check.name:<{width}}  ({r.check.table}){extra}")
    failed = sum(r.status == "fail" for r in results)
    warned = sum(r.status == "warn" for r in results)
    print(f"{len(results)} checks: {len(results) - failed - warned} passed, {warned} warnings, "
          f"{failed} failed")  # fmt: skip
    return 1 if failed else 0
