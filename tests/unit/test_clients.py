"""clients: wire formats, Kafka auth settings, registries (no network, no AWS)."""

from __future__ import annotations

import io
import json
import struct
import urllib.error
import uuid
import zlib
from typing import Any

import pytest

from clients.kafka import MSK_IAM_JAVA, KafkaSettings, java_properties, parse_kv
from clients.registry import ConfluentRegistry, GlueRegistry, RegistrySettings
from clients.wire import ConfluentWire, DecodeError, GlueWire, wire_format
from flink_jobs.core.decoder import AvroDecoder
from flink_jobs.core.runtime_config import msf_argv, sql_kafka_properties
from generator.faults import Emission
from generator.serde import load_schema_str
from generator.sinks import KafkaSink, avro_serializer

from .stream.conftest import claim, ts

SCHEMA = load_schema_str()
VID = "4b2d1c3e-1111-4a2b-9c3d-0123456789ab"


# ----------------------------------------------------------------------------------- wire
def test_confluent_frame_split_roundtrip():
    framed = ConfluentWire().frame(7, b"body")
    assert framed == b"\x00" + struct.pack(">I", 7) + b"body"
    assert ConfluentWire().split(framed) == (7, b"body")


def test_glue_frame_split_roundtrip():
    framed = GlueWire().frame(VID, b"body")
    assert framed[:2] == b"\x03\x00" and len(framed) == 18 + 4
    assert GlueWire().split(framed) == (VID, b"body")


def test_glue_zlib_body_is_inflated():
    framed = b"\x03\x05" + uuid.UUID(VID).bytes + zlib.compress(b"body")
    assert GlueWire().split(framed) == (VID, b"body")


@pytest.mark.parametrize(
    "data",
    [
        b"\x00\x00\x00\x00\x01avro",  # Confluent bytes reaching a Glue consumer
        b"\x03\x09" + b"\x00" * 16,  # unknown compression byte
        b"\x03\x00" + b"\x00" * 10,  # truncated
        b'{"event_id": "x"}',
        b"\x03\x05" + b"\x00" * 16 + b"not zlib",
    ],
)
def test_glue_rejects_foreign_headers(data):
    with pytest.raises(DecodeError) as exc:
        GlueWire().split(data)
    assert exc.value.reason == "not_glue_avro"


def test_unknown_wire_format():
    with pytest.raises(ValueError, match="unknown wire format"):
        wire_format("protobuf")


# ---------------------------------------------------------------------------------- kafka
def test_parse_kv():
    assert parse_kv(["a=1", "b=x=y"]) == {"a": "1", "b": "x=y"}
    assert parse_kv(None) == {}
    with pytest.raises(ValueError):
        parse_kv(["novalue"])


def test_java_properties():
    assert java_properties("plaintext") == {}
    props = java_properties("msk-iam", {"client.id": "x"})
    assert props == {**MSK_IAM_JAVA, "client.id": "x"}
    assert java_properties("msk-iam", {"security.protocol": "SSL"})["security.protocol"] == "SSL"
    with pytest.raises(ValueError):
        java_properties("scram")


def test_librdkafka_plaintext():
    conf = KafkaSettings("b:9092").librdkafka({"acks": "all"})
    assert conf == {"bootstrap.servers": "b:9092", "acks": "all"}


def test_librdkafka_msk_iam_token_callback():
    calls: list[str] = []

    def provider(region: str) -> tuple[str, int]:
        calls.append(region)
        return "tok", 1_700_000_000_000

    conf = KafkaSettings("b:9098", "msk-iam", "eu-west-1").librdkafka(token_provider=provider)
    assert conf["security.protocol"] == "SASL_SSL" and conf["sasl.mechanisms"] == "OAUTHBEARER"
    assert conf["oauth_cb"]("ignored") == ("tok", 1_700_000_000.0)  # seconds for librdkafka
    assert calls == ["eu-west-1"]


def test_librdkafka_msk_iam_needs_region():
    with pytest.raises(ValueError, match="region"):
        KafkaSettings("b:9098", "msk-iam").librdkafka()


def test_settings_from_env():
    env = {"KAFKA_BOOTSTRAP": "msk:9098", "KAFKA_AUTH": "msk-iam", "AWS_REGION": "eu-west-1"}
    s = KafkaSettings.from_env(env=env)
    assert (s.bootstrap_servers, s.auth, s.region) == ("msk:9098", "msk-iam", "eu-west-1")
    assert s.with_bootstrap(None) is s
    assert s.with_bootstrap("other:9098").bootstrap_servers == "other:9098"
    assert KafkaSettings.from_env("x:1", env={}).bootstrap_servers == "x:1"


# ------------------------------------------------------------------------------- registry
class _Resp(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def test_confluent_registry_lookup_and_register():
    seen: list[tuple[str, str | None]] = []

    def opener(target: Any, timeout: float):
        url = getattr(target, "full_url", target)
        method = getattr(target, "method", "GET")
        seen.append((method, url))
        if url.endswith("/schemas/ids/404"):
            raise urllib.error.HTTPError(url, 404, "x", {}, None)
        return _Resp(json.dumps({"id": 3, "schema": SCHEMA}).encode())

    reg = ConfluentRegistry("http://r:8081/", opener=opener)
    assert reg.id_for("t-value", SCHEMA, auto_register=True) == 3
    assert reg.id_for("t-value", SCHEMA, auto_register=False) == 3
    assert reg.fetch(3) == SCHEMA and reg.fetch(404) is None
    assert seen[:2] == [
        ("POST", "http://r:8081/subjects/t-value/versions"),
        ("POST", "http://r:8081/subjects/t-value"),  # lookup only: no new version
    ]


class FakeGlue:
    class exceptions:
        class EntityNotFoundException(Exception):
            pass

    def __init__(self, statuses: list[str] | None = None) -> None:
        self.statuses = statuses or ["AVAILABLE"]
        self.calls: list[str] = []

    def register_schema_version(self, SchemaId, SchemaDefinition):
        self.calls.append("register")
        assert SchemaId == {"RegistryName": "reg", "SchemaName": "t-value"}
        return {"SchemaVersionId": VID, "Status": self.statuses.pop(0)}

    def get_schema_version(self, SchemaVersionId):
        self.calls.append("get")
        if SchemaVersionId != VID:
            raise self.exceptions.EntityNotFoundException()
        status = self.statuses.pop(0) if self.statuses else "AVAILABLE"
        return {"SchemaDefinition": SCHEMA, "Status": status}

    def get_schema_by_definition(self, SchemaId, SchemaDefinition):
        self.calls.append("by_definition")
        return {"SchemaVersionId": VID, "Status": "AVAILABLE"}


def test_glue_registry_waits_for_async_compatibility_check():
    glue = FakeGlue(["PENDING", "PENDING", "AVAILABLE"])
    reg = GlueRegistry("reg", client=glue, poll_s=0)
    assert reg.id_for("t-value", SCHEMA, auto_register=True) == VID
    assert glue.calls == ["register", "get", "get"]


def test_glue_registry_rejected_version_fails():
    reg = GlueRegistry("reg", client=FakeGlue(["FAILURE"]), poll_s=0)
    with pytest.raises(RuntimeError, match="rejected"):
        reg.id_for("t-value", SCHEMA, auto_register=True)


def test_glue_registry_lookup_and_fetch():
    glue = FakeGlue()
    reg = GlueRegistry("reg", client=glue)
    assert reg.id_for("t-value", SCHEMA, auto_register=False) == VID
    assert reg.fetch(VID) == SCHEMA
    assert reg.fetch(str(uuid.uuid4())) is None  # poison -> DLQ, not a restart


def test_registry_settings():
    env = {"SCHEMA_REGISTRY_KIND": "glue", "GLUE_REGISTRY": "r", "AWS_REGION": "eu-west-1"}
    s = RegistrySettings.from_env(env=env)
    assert isinstance(s.build(FakeGlue()), GlueRegistry)
    assert isinstance(RegistrySettings().with_url("http://x").build(), ConfluentRegistry)
    with pytest.raises(ValueError):
        RegistrySettings(kind="apicurio").build()


# ------------------------------------------------------------- end to end, Glue framing
def test_producer_and_job_agree_on_glue_framing():
    """Generator serializer -> Glue bytes -> the job's decoder, same record back."""
    rec = claim("6f1c1f3e-8f0a-4b4e-9b1a-1a2b3c4d5e6f", ts(1))
    data = avro_serializer(SCHEMA, VID, GlueWire())(rec, "t")
    decoder = AvroDecoder(GlueRegistry("reg", client=FakeGlue()).fetch, SCHEMA, "glue")
    assert decoder.decode(data) == rec
    with pytest.raises(DecodeError) as exc:  # Confluent bytes on an AWS deployment
        decoder.decode(ConfluentWire().frame(1, b"x"))
    assert exc.value.reason == "not_glue_avro"


class FakeProducer:
    def __init__(self) -> None:
        self.sent: list[bytes] = []

    def produce(self, topic, *, key, value, timestamp, on_delivery):
        self.sent.append(value)
        on_delivery(None, None)

    def poll(self, timeout):
        return 0

    def flush(self, timeout):
        return 0


def test_kafka_sink_from_config_glue():
    prod = FakeProducer()
    glue = FakeGlue()
    sink = KafkaSink.from_config(
        "t",
        KafkaSettings("msk:9098", "msk-iam", "eu-west-1"),
        RegistrySettings(kind="glue", glue_registry="reg"),
        auto_register=False,
        producer=prod,
        glue_client=glue,
    )
    rec = claim("6f1c1f3e-8f0a-4b4e-9b1a-1a2b3c4d5e6f", ts(1))
    sink.send(Emission(0, "POL-1", rec, None, rec["event_time"]))
    sink.close()
    assert glue.calls == ["by_definition"]  # AWS: schema owned by Terraform, only looked up
    assert GlueWire().split(prod.sent[0])[0] == VID


# ------------------------------------------------------------------ Managed Flink config
def test_msf_argv(tmp_path):
    assert msf_argv(tmp_path / "missing.json") is None
    path = tmp_path / "application_properties.json"
    path.write_text(
        json.dumps(
            [
                {"PropertyGroupId": "kinesis.analytics.flink.run.options",
                 "PropertyMap": {"python": "flink_jobs/claims_job.py"}},
                {"PropertyGroupId": "ClaimsJob",
                 "PropertyMap": {"kafka-auth": "msk-iam", "bootstrap-servers": "b:9098"}},
                {"PropertyGroupId": "KafkaProperties", "PropertyMap": {"client.id": "claims"}},
            ]
        )
    )  # fmt: skip
    assert msf_argv(path) == [
        "--bootstrap-servers", "b:9098", "--kafka-auth", "msk-iam",
        "--kafka-property", "client.id=claims",
    ]  # fmt: skip


def test_msf_argv_is_parsed_by_the_job(tmp_path):
    pytest.importorskip("pyflink")
    from flink_jobs.claims_job import kafka_properties, parse_args

    a = parse_args(["--kafka-auth", "msk-iam", "--kafka-property", "client.id=claims"])
    assert kafka_properties(a) == {**MSK_IAM_JAVA, "client.id": "claims"}


def test_sql_kafka_properties_escapes_quotes():
    out = sql_kafka_properties({"sasl.jaas.config": "Mod required x='y';"})
    assert out == ",\n            'properties.sasl.jaas.config' = 'Mod required x=''y'';'"
    assert sql_kafka_properties({}) == ""
