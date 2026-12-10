#!/usr/bin/env bash
# Build the AWS artifacts into dist/aws/ (input of infra/terraform/envs/dev):
#   flink-app.zip                     Managed Flink application
#   spark/{main.py,spark_jobs.zip,spark-kafka-msk.jar}   EMR Serverless job
# Needs: JDK 11+ and Maven (jars), uv (manylinux x86_64 / CPython 3.11 wheels; Python 3.11 for
# the check). Archives are written with Python's zipfile, reproducibly. Inputs are pinned.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
ART="$ROOT/infra/artifacts"
OUT="$ROOT/dist/aws"
BUILD="$OUT/build"
rm -rf "$BUILD" "$OUT/flink-app.zip" "$OUT/spark"
mkdir -p "$BUILD/flink/lib" "$BUILD/flink/site-packages" "$BUILD/spark/pkg" "$OUT/spark"

wheels() {  # target-dir requirements-file [extra uv args]
  uv pip install --quiet --target "$1" --python-version 3.11 \
    --python-platform x86_64-manylinux_2_17 --only-binary :all: -r "$2" "${@:3}"
}

copy_pkgs() {  # dest pkg...
  local dest="$1"; shift
  for p in "$@"; do
    (cd "$ROOT" && find "$p" -type f ! -path "*/__pycache__/*" ! -name "*.pyc" \
      -exec install -D -m 0644 {} "$dest/{}" \;)
  done
}

zipdir() {  # src-dir out.zip
  python3 - "$1" "$2" <<'PY'
import os, sys, zipfile
src, out = sys.argv[1], sys.argv[2]
with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
    for base, dirs, files in os.walk(src):
        dirs.sort()
        for f in sorted(files):
            path = os.path.join(base, f)
            info = zipfile.ZipInfo.from_file(path, os.path.relpath(path, src))
            info.date_time = (2026, 1, 1, 0, 0, 0)  # reproducible: same input, same zip
            with open(path, "rb") as fh:
                z.writestr(info, fh.read(), zipfile.ZIP_DEFLATED)
PY
}

echo "== flink: jar"
mvn -q -B -f "$ART/flink/pom.xml" package
cp "$ART/flink/target/pyflink-dependencies.jar" "$BUILD/flink/lib/"
echo "== flink: python"
wheels "$BUILD/flink/site-packages" "$ART/flink/requirements.txt"
copy_pkgs "$BUILD/flink/site-packages" clients rules_engine flink_jobs schemas
cp "$ART/flink/main.py" "$BUILD/flink/"
zipdir "$BUILD/flink" "$OUT/flink-app.zip"

echo "== spark: jar"
mvn -q -B -f "$ART/spark/pom.xml" package
cp "$ART/spark/target/spark-kafka-msk.jar" "$OUT/spark/"
echo "== spark: python"
wheels "$BUILD/spark/pkg" "$ART/spark/requirements.txt" --no-deps
rm -rf "$BUILD/spark/pkg"/*.dist-info "$BUILD/spark/pkg/bin"
copy_pkgs "$BUILD/spark/pkg" clients spark_jobs
zipdir "$BUILD/spark/pkg" "$OUT/spark/spark_jobs.zip"
cp "$ART/spark/main.py" "$OUT/spark/"

rm -rf "$BUILD"
# CPython 3.11 = the Managed Flink runtime: lets the check import the job from the zip
uv run --quiet --no-project --python 3.11 python "$ART/check_artifacts.py" "$OUT"
