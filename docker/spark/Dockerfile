# Spark 4.1 (local mode) + Delta 4.2 for the lake jobs. On AWS the same code runs on
# EMR Serverless (ADR 0004); locally it runs as `docker compose run --rm spark ...`.
FROM eclipse-temurin:17-jre-jammy

COPY --from=ghcr.io/astral-sh/uv:0.11.32 /uv /usr/local/bin/uv

ENV UV_PYTHON_INSTALL_DIR=/opt/python \
    VIRTUAL_ENV=/opt/venv \
    PATH=/opt/venv/bin:$PATH \
    PYTHONPATH=/opt/app \
    PYTHONDONTWRITEBYTECODE=1 \
    PYSPARK_PYTHON=/opt/venv/bin/python \
    SPARK_JARS_PREINSTALLED=1 \
    LAKE_ROOT=/lake

COPY docker/spark/requirements.txt /tmp/requirements.txt
RUN uv venv /opt/venv --python 3.11 \
 && uv pip install --no-cache -r /tmp/requirements.txt

COPY docker/spark/jars.txt docker/spark/fetch_jars.py /tmp/
RUN python /tmp/fetch_jars.py /tmp/jars.txt && chmod -R a+rX /opt/python /opt/venv

WORKDIR /opt/app
COPY clients ./clients
COPY spark_jobs ./spark_jobs
