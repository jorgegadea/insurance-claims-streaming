"""Job configuration sources, kept out of the PyFlink wiring so they are unit-testable.

Local / CI: command-line flags (docker/flink/submit.sh).
Amazon Managed Service for Apache Flink: no command line. The service writes the
application's runtime properties to /etc/flink/application_properties.json as
[{"PropertyGroupId": ..., "PropertyMap": {...}}]. Terraform sets two groups:

  ClaimsJob        flag name (without --) -> value, e.g. {"kafka-auth": "msk-iam"}
  KafkaProperties  extra Kafka client properties, passed as --kafka-property k=v

(`kinesis.analytics.flink.run.options` is the service's own group: entry point and jar.)
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path

MSF_PROPERTIES = Path("/etc/flink/application_properties.json")
JOB_GROUP = "ClaimsJob"
KAFKA_GROUP = "KafkaProperties"


def msf_argv(path: Path = MSF_PROPERTIES) -> list[str] | None:
    """argv equivalent of the runtime properties, or None when not running on MSF."""
    if not path.exists():
        return None
    groups = {g["PropertyGroupId"]: g["PropertyMap"] for g in json.loads(path.read_text())}
    argv: list[str] = []
    for key, value in sorted(groups.get(JOB_GROUP, {}).items()):
        argv += [f"--{key}", str(value)]
    for key, value in sorted(groups.get(KAFKA_GROUP, {}).items()):
        argv += ["--kafka-property", f"{key}={value}"]
    return argv


def _sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def sql_kafka_properties(props: Mapping[str, str]) -> str:
    """Kafka client properties as Flink SQL connector options ('properties.<k>' = '<v>')."""
    return "".join(
        f",\n            {_sql_str('properties.' + k)} = {_sql_str(v)}"
        for k, v in sorted(props.items())
    )
