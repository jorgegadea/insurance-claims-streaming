"""Kafka client settings for the local stack (plaintext) and MSK Serverless (IAM only).

Two client families need the same intent expressed differently:
- librdkafka (confluent-kafka: generator, tools): SASL OAUTHBEARER with a token callback from
  aws-msk-iam-sasl-signer-python
- Java (Flink KafkaSource/KafkaSink, Spark kafka source): SASL AWS_MSK_IAM with the
  aws-msk-iam-auth login module, which must be on the classpath (Flink uber-jar, EMR ships it)

Settings come from the environment so the same container image runs everywhere.
"""

from __future__ import annotations

import os
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

AUTH_MODES = ("plaintext", "msk-iam")

MSK_IAM_JAVA: dict[str, str] = {
    "security.protocol": "SASL_SSL",
    "sasl.mechanism": "AWS_MSK_IAM",
    "sasl.jaas.config": "software.amazon.msk.auth.iam.IAMLoginModule required;",
    "sasl.client.callback.handler.class": ("software.amazon.msk.auth.iam.IAMClientCallbackHandler"),
}

TokenProvider = Callable[[str], tuple[str, int]]  # region -> (token, expiry epoch ms)


def parse_kv(items: Iterable[str] | None) -> dict[str, str]:
    """['a=1', 'b=x=y'] -> {'a': '1', 'b': 'x=y'} (split on the first '=')."""
    out: dict[str, str] = {}
    for item in items or ():
        key, sep, value = item.partition("=")
        if not sep or not key.strip():
            raise ValueError(f"expected key=value, got {item!r}")
        out[key.strip()] = value
    return out


def java_properties(auth: str, extra: Mapping[str, str] | None = None) -> dict[str, str]:
    """Kafka client properties for Java clients (Flink, Spark). `extra` wins."""
    if auth not in AUTH_MODES:
        raise ValueError(f"unknown auth {auth!r}; expected one of {AUTH_MODES}")
    props = dict(MSK_IAM_JAVA) if auth == "msk-iam" else {}
    props.update(extra or {})
    return props


def _msk_token(region: str) -> tuple[str, int]:  # pragma: no cover - needs AWS credentials
    from aws_msk_iam_sasl_signer import MSKAuthTokenProvider

    token, expiry_ms = MSKAuthTokenProvider.generate_auth_token(region)
    return str(token), int(expiry_ms)


@dataclass(frozen=True)
class KafkaSettings:
    bootstrap_servers: str
    auth: str = "plaintext"
    region: str | None = None
    extra: Mapping[str, str] = field(default_factory=dict)

    @classmethod
    def from_env(cls, bootstrap_default: str = "localhost:9092",
                 env: Mapping[str, str] | None = None) -> KafkaSettings:  # fmt: skip
        e = os.environ if env is None else env
        return cls(
            bootstrap_servers=e.get("KAFKA_BOOTSTRAP", bootstrap_default),
            auth=e.get("KAFKA_AUTH", "plaintext"),
            region=e.get("AWS_REGION") or e.get("AWS_DEFAULT_REGION"),
        )

    def with_bootstrap(self, bootstrap_servers: str | None) -> KafkaSettings:
        if not bootstrap_servers:
            return self
        return KafkaSettings(bootstrap_servers, self.auth, self.region, self.extra)

    def librdkafka(self, conf: Mapping[str, Any] | None = None,
                   token_provider: TokenProvider | None = None) -> dict[str, Any]:  # fmt: skip
        """confluent-kafka config: bootstrap + auth + caller's conf (+ extra, which wins)."""
        if self.auth not in AUTH_MODES:
            raise ValueError(f"unknown auth {self.auth!r}; expected one of {AUTH_MODES}")
        out: dict[str, Any] = {"bootstrap.servers": self.bootstrap_servers, **(conf or {})}
        if self.auth == "msk-iam":
            if not self.region:
                raise ValueError("msk-iam needs a region (AWS_REGION)")
            provider = token_provider or _msk_token
            region = self.region

            def oauth_cb(_config: str) -> tuple[str, float]:
                token, expiry_ms = provider(region)
                return token, expiry_ms / 1000  # librdkafka wants seconds

            out |= {
                "security.protocol": "SASL_SSL",
                "sasl.mechanisms": "OAUTHBEARER",
                "oauth_cb": oauth_cb,
            }
        out.update(self.extra)
        return out

    def java(self) -> dict[str, str]:
        return java_properties(self.auth, self.extra)
