from __future__ import annotations

import pytest
import yaml

from spark_jobs.quality import (
    DEFAULT_SUITE,
    QualityConfigError,
    Result,
    load_suite,
    report,
    run_suite,
    store_results,
)


@pytest.fixture(scope="module")
def views(spark):
    spark.createDataFrame(
        [(1, "a", 5.0, 10), (2, "b", -1.0, 20), (2, "zz", None, 99), (None, "a", 3.0, 10)],
        "id int, cat string, amount double, parent_id int",
    ).createOrReplaceTempView("t_child")
    spark.createDataFrame([(10,), (20,)], "parent_id int").createOrReplaceTempView("t_parent")


def suite(tmp_path, *checks):
    path = tmp_path / "suite.yaml"
    path.write_text(yaml.safe_dump({"version": 1, "checks": list(checks)}))
    return load_suite(path)


@pytest.mark.parametrize(
    ("spec", "violations"),
    [
        ({"check": "unique", "column": "id"}, 1),
        ({"check": "not_null", "columns": ["id", "amount"]}, 2),
        ({"check": "accepted_values", "column": "cat", "values": ["a", "b"]}, 1),
        ({"check": "range", "column": "amount", "min": 0}, 1),
        ({"check": "range", "column": "amount", "min": 0, "max": 4}, 2),
        (
            {
                "check": "relationship",
                "column": "parent_id",
                "to": "t_parent",
                "to_column": "parent_id",
            },
            1,
        ),
        ({"check": "condition", "violation": "cat = 'a' AND amount > 4"}, 1),
        ({"check": "sql", "sql": "SELECT count(*) FROM t_child WHERE parent_id = 10"}, 2),
    ],
)
def test_each_check_type_counts_violations(spark, views, tmp_path, spec, violations):
    checks = suite(tmp_path, {"table": "t_child", "severity": "error", **spec})
    [result] = run_suite(spark, checks)
    assert result.violations == violations and result.rows == 4 and result.status == "fail"


def test_warn_does_not_fail_the_run(spark, views, tmp_path, capsys):
    checks = suite(
        tmp_path,
        {"table": "t_child", "check": "unique", "column": "id", "severity": "warn"},
        {"table": "t_parent", "check": "unique", "column": "parent_id", "severity": "error"},
    )
    results = run_suite(spark, checks)
    assert [r.status for r in results] == ["warn", "pass"]
    assert report(results) == 0
    assert "1 warnings, 0 failed" in capsys.readouterr().out


def test_error_fails_the_run(spark, views, tmp_path):
    checks = suite(
        tmp_path, {"table": "t_child", "check": "unique", "column": "id", "severity": "error"}
    )
    assert report(run_suite(spark, checks)) == 1


@pytest.mark.parametrize(
    "spec",
    [
        {"table": "t", "check": "nope", "severity": "error"},
        {"table": "t", "check": "unique", "column": "id", "severity": "fatal"},
        {"table": "t", "check": "range", "column": "x", "severity": "error"},
        {"table": "t", "check": "unique", "severity": "error"},
    ],
)
def test_bad_config_fails_fast(tmp_path, spec):
    with pytest.raises(QualityConfigError):
        suite(tmp_path, spec)


def test_duplicate_names_rejected(tmp_path):
    spec = {"table": "t", "check": "unique", "column": "id", "severity": "error"}
    with pytest.raises(QualityConfigError):
        suite(tmp_path, spec, spec)


def test_shipped_suite_loads():
    checks = load_suite(DEFAULT_SUITE)
    assert len(checks) >= 25
    assert {c.table for c in checks} >= {"silver_events", "silver_claims", "gold_fact_claim"}
    assert [c.name for c in load_suite()] == [c.name for c in checks]  # packaged default


def test_suite_loads_from_a_zip(tmp_path):
    """EMR ships spark_jobs as a --py-files zip: the default suite must not need a real path."""
    import subprocess
    import sys
    import zipfile
    from pathlib import Path

    root = Path(__file__).parents[2]
    archive = tmp_path / "spark_jobs.zip"
    with zipfile.ZipFile(archive, "w") as z:
        for f in (root / "spark_jobs").rglob("*"):
            if f.is_file() and "__pycache__" not in f.parts:
                z.write(f, f.relative_to(root))
    code = (
        "import sys; sys.path.insert(0, sys.argv[1]);"
        "from spark_jobs.quality import load_suite; import spark_jobs.quality as q;"
        "assert '.zip' in q.__file__, q.__file__; print(len(load_suite()))"
    )
    out = subprocess.run(
        [sys.executable, "-c", code, str(archive)], capture_output=True, text=True, cwd=tmp_path
    )
    assert out.returncode == 0, out.stderr
    assert int(out.stdout) >= 25


def test_results_are_appended_to_delta(spark, views, tmp_path):
    checks = suite(
        tmp_path, {"table": "t_child", "check": "unique", "column": "id", "severity": "warn"}
    )
    path = str(tmp_path / "dq")
    results: list[Result] = run_suite(spark, checks)
    store_results(spark, results, path)
    store_results(spark, results, path)
    df = spark.read.format("delta").load(path)
    assert df.count() == 2 and df.select("run_id").distinct().count() == 2
    assert df.first().status == "warn"
