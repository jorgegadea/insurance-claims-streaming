# One image for the Flink cluster (JobManager/TaskManager) and the tooling
# (generator, verifier): same Python, same code, same dependency versions.
FROM flink:1.20.1-scala_2.12-java17

ARG KAFKA_CONNECTOR_VERSION=3.3.0-1.20

COPY --from=ghcr.io/astral-sh/uv:0.11.32 /uv /usr/local/bin/uv

# PyFlink 1.20 supports Python <= 3.11; the image ships 3.10, so uv installs a standalone 3.11.
ENV UV_PYTHON_INSTALL_DIR=/opt/python \
    VIRTUAL_ENV=/opt/venv \
    PATH=/opt/venv/bin:$PATH \
    PYTHONPATH=/opt/app \
    PYTHONDONTWRITEBYTECODE=1

COPY docker/flink/requirements.txt /tmp/requirements.txt
RUN uv venv /opt/venv --python 3.11 \
 && uv pip install --no-cache -r /tmp/requirements.txt \
 && chmod -R a+rX /opt/python /opt/venv

# Kafka connector (DataStream KafkaSink + SQL 'kafka' source), shaded.
# zstd-jni is NOT bundled in the connector: without it the source dies with
# NoClassDefFoundError on the first zstd-compressed batch (our producer uses zstd).
ARG ZSTD_JNI_VERSION=1.5.6-4
RUN wget -q -P /opt/flink/lib \
    "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar" \
 && wget -q -P /opt/flink/lib \
    "https://repo1.maven.org/maven2/com/github/luben/zstd-jni/${ZSTD_JNI_VERSION}/zstd-jni-${ZSTD_JNI_VERSION}.jar"

# Checkpoints/savepoints volume, writable by the flink user.
RUN mkdir -p /flink-data && chown -R flink:flink /flink-data

WORKDIR /opt/app
COPY schemas ./schemas
COPY clients ./clients
COPY rules_engine ./rules_engine
COPY generator ./generator
COPY flink_jobs ./flink_jobs
COPY tools ./tools
COPY docker/flink/submit.sh /opt/app/submit.sh
