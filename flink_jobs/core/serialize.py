"""JSON payloads for the output topics. Flat, explicit, Spark-friendly.

Money as string (Spark casts to decimal(12,2)); timestamps ISO-8601 UTC with millis.
"""

from __future__ import annotations

import base64
import json
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

from flink_jobs.core.envelope import Envelope, SourcePosition
from rules_engine.models import EvaluationOutcome

_POLICY_FIELDS = (
    "product",
    "province",
    "coverage_limit",
    "annual_premium",
    "start_date",
    "end_date",
)
_CLAIM_FIELDS = ("claim_id", "amount", "cause")


def _iso_ms(ts: datetime) -> str:
    return ts.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _json_value(v: Any) -> Any:
    if isinstance(v, Decimal):
        return str(v)
    if isinstance(v, datetime):
        return _iso_ms(v)
    if isinstance(v, date):
        return v.isoformat()
    return v


def to_json(payload: dict[str, Any]) -> str:
    return json.dumps(payload, separators=(",", ":"), sort_keys=True, default=_json_value)


def _source(src: SourcePosition) -> dict[str, Any]:
    return {"partition": src.partition, "offset": src.offset}


def flatten(env: Envelope) -> dict[str, Any]:
    r, p = env.record, env.record["payload"]
    out: dict[str, Any] = {
        "event_id": r["event_id"],
        "event_type": r["event_type"],
        "event_time": _iso_ms(r["event_time"]),
        "policy_id": r["policy_id"],
    }
    for f in (*_POLICY_FIELDS, *_CLAIM_FIELDS):
        out[f] = _json_value(p.get(f))
    return out


def _failed_rules(outcome: EvaluationOutcome) -> list[dict[str, Any]]:
    return [
        {"rule_id": f.rule_id, "rule_version": f.rule_version,
         "severity": f.severity.name, "reason": f.reason, "metadata": f.metadata}
        for f in outcome.failed
    ]  # fmt: skip


def validated_payload(env: Envelope, outcome: EvaluationOutcome, late: bool) -> dict[str, Any]:
    return flatten(env) | {
        "decision": outcome.decision.value,
        "failed_rules": _failed_rules(outcome),
        "is_late": late,
        "source": _source(env.source),
    }


def alert_payload(env: Envelope, outcome: EvaluationOutcome, late: bool) -> dict[str, Any]:
    failed = outcome.failed
    return {
        "alert_id": env.event.event_id,  # one alert per event: idempotent downstream
        "event_id": env.event.event_id,
        "event_type": env.event.event_type.value,
        "event_time": _iso_ms(env.event.event_time),
        "policy_id": env.event.policy_id,
        "claim_id": env.event.claim_id,
        "amount": _json_value(env.event.amount),
        "decision": outcome.decision.value,
        "max_severity": max(f.severity for f in failed).name,
        "failed_rules": _failed_rules(outcome),
        "is_late": late,
    }


def late_payload(env: Envelope, watermark_ms: int) -> dict[str, Any]:
    return {
        "event_id": env.event.event_id,
        "event_type": env.event.event_type.value,
        "event_time": _iso_ms(env.event.event_time),
        "policy_id": env.event.policy_id,
        "watermark": _iso_ms(datetime.fromtimestamp(watermark_ms / 1000, tz=UTC)),
        "behind_watermark_ms": watermark_ms - env.event_time_ms,
        "source": _source(env.source),
    }


def dlq_payload(
    raw: bytes | None, src: SourcePosition, stage: str, reason: str, detail: str,
    event_id: str | None = None,
) -> dict[str, Any]:  # fmt: skip
    return {
        "stage": stage,  # deserialize | validate
        "reason": reason,
        "detail": detail[:500],
        "event_id": event_id,
        "key": src.key,
        "source": _source(src),
        "raw_b64": base64.b64encode(raw).decode() if raw else None,
    }
