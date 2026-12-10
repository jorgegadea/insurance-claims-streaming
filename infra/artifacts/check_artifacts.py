"""Check the AWS artifacts against what Terraform tells the services to load.

    python infra/artifacts/check_artifacts.py dist/aws

Managed Flink fails at start-up, minutes after an apply, if `python`, `jarfile` or `pyFiles`
(infra/terraform/modules/flink/main.tf) point at nothing; EMR fails at the first job run.
This makes both failures happen at build time instead. When the local interpreter matches
the runtime (CPython 3.11, x86_64 Linux) it also imports the job's modules from the zip.
"""

from __future__ import annotations

import platform
import re
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FLINK_TF = ROOT / "infra" / "terraform" / "modules" / "flink" / "main.tf"
SPARK_TF = ROOT / "infra" / "terraform" / "modules" / "spark" / "main.tf"

JAR_CLASSES = {
    "pyflink-dependencies.jar": [
        "org/apache/flink/connector/kafka/sink/KafkaSink.class",
        "org/apache/flink/streaming/connectors/kafka/table/KafkaDynamicTableFactory.class",
        "org/apache/kafka/clients/producer/KafkaProducer.class",  # unshaded on purpose
        "software/amazon/msk/auth/iam/IAMClientCallbackHandler.class",
        "com/github/luben/zstd/Zstd.class",  # our producer compresses with zstd
    ],
    "spark-kafka-msk.jar": [
        "org/apache/spark/sql/kafka010/KafkaSourceProvider.class",
        "org/apache/kafka/clients/consumer/KafkaConsumer.class",
        "org/apache/commons/pool2/impl/GenericKeyedObjectPool.class",
        "software/amazon/msk/auth/iam/IAMClientCallbackHandler.class",
    ],
}
JAR_SERVICES = {
    "pyflink-dependencies.jar": (
        "META-INF/services/org.apache.flink.table.factories.Factory",
        "KafkaDynamicTableFactory",  # SQL 'kafka' connector of the job's source
    ),
    "spark-kafka-msk.jar": (
        "META-INF/services/org.apache.spark.sql.sources.DataSourceRegister",
        "KafkaSourceProvider",  # format("kafka")
    ),
}
FLINK_MODULES = (
    "flink_jobs/claims_job.py",
    "clients/wire.py",
    "rules_engine/config/rules.yaml",
    "schemas/insurance_event.v1.avsc",
    "yaml/__init__.py",
    "boto3/__init__.py",
)
FORBIDDEN_IN_SPARK_JAR = ("software/amazon/awssdk/", "scala/", "com/fasterxml/jackson/")

failures: list[str] = []


def check(ok: bool, msg: str) -> None:
    print(f"{'ok  ' if ok else 'FAIL'} {msg}")
    if not ok:
        failures.append(msg)


def run_options() -> dict[str, str]:
    """python / jarfile / pyFiles as Terraform sets them (kinesis.analytics.flink.run.options)."""
    text = FLINK_TF.read_text(encoding="utf-8")
    return dict(re.findall(r'^\s+(python|jarfile|pyFiles)\s*=\s*"([^"]+)"', text, re.M))


def check_jar(jar: zipfile.ZipFile, name: str) -> None:
    names = set(jar.namelist())
    for cls in JAR_CLASSES[name]:
        check(cls in names, f"{name}: {cls}")
    service, impl = JAR_SERVICES[name]
    check(service in names and impl in jar.read(service).decode(), f"{name}: service {impl}")


def check_flink(zip_path: Path) -> None:
    check(zip_path.exists(), f"{zip_path.name} exists")
    if not zip_path.exists():
        return
    opts = run_options()
    check(set(opts) == {"python", "jarfile", "pyFiles"}, f"run options parsed from TF: {opts}")
    with zipfile.ZipFile(zip_path) as z:
        names = set(z.namelist())
        site = opts.get("pyFiles", "site-packages/").rstrip("/")
        for path in (opts.get("python", ""), opts.get("jarfile", "")):
            check(path in names, f"flink zip has {path} (run options)")
        for mod in FLINK_MODULES:
            check(f"{site}/{mod}" in names, f"flink zip has {site}/{mod}")
        so = [n for n in names if n.startswith(f"{site}/fastavro/") and n.endswith(".so")]
        check(bool(so) and all("cpython-311-x86_64-linux-gnu" in n for n in so),
              f"fastavro built for CPython 3.11 x86_64 ({len(so)} extensions)")  # fmt: skip
        check(not any(n.startswith(f"{site}/pyflink/") for n in names),
              "PyFlink not bundled (provided by the runtime)")  # fmt: skip
        check(not any(n.startswith(f"{site}/generator/") for n in names),
              "generator not bundled (job does not need faker)")  # fmt: skip
        jar_path = opts.get("jarfile", "")
        if jar_path in names:
            with tempfile.TemporaryDirectory() as tmp:
                z.extract(jar_path, tmp)
                with zipfile.ZipFile(Path(tmp) / jar_path) as jar:
                    check_jar(jar, "pyflink-dependencies.jar")
        if sys.version_info[:2] == (3, 11) and platform.machine() == "x86_64":
            smoke_import(z, site)


def smoke_import(z: zipfile.ZipFile, site: str) -> None:
    """Import the job's pure modules with only the zip's site-packages on the path."""
    with tempfile.TemporaryDirectory() as tmp:
        z.extractall(tmp)
        code = (
            "import sys; sys.path.insert(0, sys.argv[1]);"
            "import fastavro, yaml, boto3;"
            "from clients.schema import load_schema_str; from clients.registry import GlueRegistry;"
            "from flink_jobs.core.decoder import AvroDecoder;"
            "from rules_engine.registry import DEFAULT_CONFIG, load_rules;"
            "assert load_rules(DEFAULT_CONFIG) and load_schema_str(); print('imports ok')"
        )
        out = subprocess.run([sys.executable, "-I", "-c", code, str(Path(tmp) / site)],
                             capture_output=True, text=True, cwd=tmp)  # fmt: skip
        check(out.returncode == 0, f"job modules import from the zip {out.stderr.strip()[-300:]}")


def check_spark(spark_dir: Path) -> None:
    tf = SPARK_TF.read_text(encoding="utf-8")
    expected = re.search(r"objects\s*=\s*\{([^}]*)\}", tf)
    files = re.findall(r'"([^"]+)"', expected.group(1)) if expected else []
    check(sorted(files) == ["main.py", "spark-kafka-msk.jar", "spark_jobs.zip"],
          f"spark objects parsed from TF: {files}")  # fmt: skip
    for f in files:
        check((spark_dir / f).exists(), f"spark/{f} exists")
    zip_path = spark_dir / "spark_jobs.zip"
    if zip_path.exists():
        with zipfile.ZipFile(zip_path) as z:
            names = set(z.namelist())
            for mod in ("spark_jobs/__main__.py", "spark_jobs/config/quality.yaml",
                        "clients/kafka.py", "yaml/__init__.py", "delta/tables.py"):  # fmt: skip
                check(mod in names, f"spark_jobs.zip has {mod}")
            check(not any(n.startswith("pyspark/") for n in names), "pyspark not bundled")
    jar_path = spark_dir / "spark-kafka-msk.jar"
    if jar_path.exists():
        with zipfile.ZipFile(jar_path) as jar:
            check_jar(jar, "spark-kafka-msk.jar")
            names = jar.namelist()
            for prefix in FORBIDDEN_IN_SPARK_JAR:
                check(not any(n.startswith(prefix) for n in names),
                      f"spark jar leaves {prefix} to the EMR release")  # fmt: skip


def main() -> int:
    out = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "dist" / "aws"
    print(f"== artifacts in {out}")
    check_flink(out / "flink-app.zip")
    check_spark(out / "spark")
    print("OK" if not failures else f"{len(failures)} check(s) failed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
