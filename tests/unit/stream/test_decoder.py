from __future__ import annotations

import copy
import io
import json
import urllib.error

import pytest
from fastavro import parse_schema

from flink_jobs.core.decoder import ConfluentAvroDecoder, DecodeError, http_schema_fetcher

from .conftest import SCHEMA_STR, StaticRegistry, claim, encode, ts


def test_decodes_and_normalises_uuid(decoder):
    rec = claim("6f1c1f3e-8f0a-4b4e-9b1a-1a2b3c4d5e6f", ts(1))
    out = decoder.decode(encode(rec))
    assert out == rec and isinstance(out["event_id"], str)


def test_writer_schema_fetched_once(decoder, registry):
    for i in range(5):
        decoder.decode(encode(claim(f"00000000-0000-4000-8000-00000000000{i}", ts(1))))
    assert registry.calls == 1


@pytest.mark.parametrize(
    ("data", "reason"),
    [
        (None, "empty_value"),
        (b"", "empty_value"),
        (b"\xff\x00\x00\x00\x01abc", "not_confluent_avro"),
        (b'{"event_id": "x"}', "not_confluent_avro"),
        (b"\x00\x00\x00", "not_confluent_avro"),  # truncated header
        (b"\x00\x00\x00\x00\x01\xff\xff\xff", "avro_decode_error"),
        (b"\x00\x00\x00\x00\x63" + b"\x00" * 10, "unknown_schema_id"),
    ],
)
def test_poison_messages(decoder, data, reason):
    with pytest.raises(DecodeError) as exc:
        decoder.decode(data)
    assert exc.value.reason == reason


def test_backward_compatible_evolution_is_absorbed():
    """Producer upgraded to v2 (new optional field). The job still reads with v1."""
    v2 = json.loads(SCHEMA_STR)
    claim_payload = v2["fields"][4]["type"][1]
    claim_payload["fields"].append({"name": "channel", "type": ["null", "string"], "default": None})
    v2_parsed = parse_schema(copy.deepcopy(v2))

    rec = claim("6f1c1f3e-8f0a-4b4e-9b1a-1a2b3c4d5e6f", ts(1))
    rec_v2 = copy.deepcopy(rec)
    rec_v2["payload"]["channel"] = "mobile_app"

    decoder = ConfluentAvroDecoder(StaticRegistry({1: SCHEMA_STR, 2: json.dumps(v2)}), SCHEMA_STR)
    assert decoder.decode(encode(rec_v2, v2_parsed, schema_id=2)) == rec  # channel dropped


class _Resp(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def test_http_fetcher(monkeypatch):
    def fake_urlopen(url, timeout):
        sid = url.rsplit("/", 1)[-1]
        if sid == "1":
            return _Resp(json.dumps({"schema": SCHEMA_STR}).encode())
        code = 404 if sid == "2" else 503
        raise urllib.error.HTTPError(url, code, "x", {}, None)

    monkeypatch.setattr("urllib.request.urlopen", fake_urlopen)
    fetch = http_schema_fetcher("http://registry:8081/")
    assert fetch(1) == SCHEMA_STR
    assert fetch(2) is None  # unknown id -> DLQ
    with pytest.raises(urllib.error.HTTPError):  # outage -> fail task, restart from checkpoint
        fetch(3)
