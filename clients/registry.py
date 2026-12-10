"""Schema registries behind one interface: fetch a writer schema, get the id to write with.

- ConfluentRegistry: Confluent-compatible REST (Redpanda locally). Integer ids.
- GlueRegistry: AWS Glue Schema Registry over boto3 (IAM, VPC endpoint). UUID version ids.
  On AWS the schema is created by Terraform from schemas/*.avsc (BACKWARD compatibility),
  so producers look the version up by definition instead of registering it.

Error contract (relied on by the Flink job, see flink_jobs.core.decoder):
`fetch` returns None when the id does not exist (poison message -> DLQ) and raises on
transient failures (the task restarts from the last checkpoint instead of dropping data).
"""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Protocol

from clients.wire import SchemaId, WireFormat, wire_format


class Registry(Protocol):
    wire: WireFormat

    def fetch(self, schema_id: Any) -> str | None: ...
    def id_for(self, subject: str, schema_str: str, auto_register: bool) -> SchemaId: ...


class ConfluentRegistry:
    wire = wire_format("confluent")

    def __init__(self, url: str, timeout: float = 5.0,
                 opener: Callable[..., Any] | None = None) -> None:  # fmt: skip
        self._base = url.rstrip("/")
        self._timeout = timeout
        self._opener = opener

    def _call(self, path: str, body: dict[str, Any] | None = None) -> Any:
        open_ = self._opener or urllib.request.urlopen  # resolved late: patchable in tests
        target: str | urllib.request.Request = f"{self._base}{path}"
        if body is not None:
            target = urllib.request.Request(
                str(target),
                data=json.dumps(body).encode(),
                headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
                method="POST",
            )
        with open_(target, timeout=self._timeout) as r:
            return json.loads(r.read())

    def fetch(self, schema_id: Any) -> str | None:
        try:
            schema: str = self._call(f"/schemas/ids/{int(schema_id)}")["schema"]
            return schema
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None
            raise  # 5xx etc.: transient

    def id_for(self, subject: str, schema_str: str, auto_register: bool) -> SchemaId:
        path = f"/subjects/{subject}" + ("/versions" if auto_register else "")
        return int(self._call(path, {"schema": schema_str})["id"])


class GlueRegistry:
    wire = wire_format("glue")

    def __init__(self, registry_name: str, region: str | None = None, client: Any = None,
                 poll_s: float = 1.0, max_polls: int = 30) -> None:  # fmt: skip
        if client is None:  # pragma: no cover - needs AWS
            import boto3

            client = boto3.client("glue", region_name=region)
        self._glue = client
        self._registry = registry_name
        self._poll_s, self._max_polls = poll_s, max_polls

    def fetch(self, schema_id: Any) -> str | None:
        try:
            out = self._glue.get_schema_version(SchemaVersionId=str(schema_id))
        except self._glue.exceptions.EntityNotFoundException:
            return None
        definition: str = out["SchemaDefinition"]
        return definition

    def id_for(self, subject: str, schema_str: str, auto_register: bool) -> SchemaId:
        ref = {"RegistryName": self._registry, "SchemaName": subject}
        if not auto_register:
            out = self._glue.get_schema_by_definition(SchemaId=ref, SchemaDefinition=schema_str)
            if out.get("Status") != "AVAILABLE":
                raise RuntimeError(f"schema version {out['SchemaVersionId']}: {out.get('Status')}")
            return str(out["SchemaVersionId"])
        out = self._glue.register_schema_version(SchemaId=ref, SchemaDefinition=schema_str)
        version_id, status = str(out["SchemaVersionId"]), out.get("Status")
        for _ in range(self._max_polls):  # compatibility check is asynchronous
            if status == "AVAILABLE":
                return version_id
            if status in ("FAILURE", "DELETING"):
                raise RuntimeError(f"schema version {version_id} rejected: {status}")
            time.sleep(self._poll_s)
            status = self._glue.get_schema_version(SchemaVersionId=version_id).get("Status")
        raise TimeoutError(f"schema version {version_id} still {status}")


@dataclass(frozen=True)
class RegistrySettings:
    kind: str = "confluent"  # confluent | glue
    url: str = "http://localhost:8081"  # confluent
    glue_registry: str = "insurance-claims"  # glue
    region: str | None = None

    @classmethod
    def from_env(cls, url_default: str = "http://localhost:8081",
                 env: Mapping[str, str] | None = None) -> RegistrySettings:  # fmt: skip
        e = os.environ if env is None else env
        return cls(
            kind=e.get("SCHEMA_REGISTRY_KIND", "confluent"),
            url=e.get("SCHEMA_REGISTRY_URL", url_default),
            glue_registry=e.get("GLUE_REGISTRY", "insurance-claims"),
            region=e.get("AWS_REGION") or e.get("AWS_DEFAULT_REGION"),
        )

    def with_url(self, url: str | None) -> RegistrySettings:
        if not url:
            return self
        return RegistrySettings(self.kind, url, self.glue_registry, self.region)

    def build(self, glue_client: Any = None) -> Registry:
        if self.kind == "confluent":
            return ConfluentRegistry(self.url)
        if self.kind == "glue":
            return GlueRegistry(self.glue_registry, self.region, glue_client)
        raise ValueError(f"unknown registry kind {self.kind!r}; expected confluent|glue")
