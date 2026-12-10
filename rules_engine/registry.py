"""Load rules from versioned YAML. Fails fast on any config error (at job startup)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

from rules_engine.base import Rule, RuleConfigError
from rules_engine.models import Severity
from rules_engine.rules import RULE_CLASSES

SUPPORTED_CONFIG_VERSION = 1
DEFAULT_CONFIG = Path(__file__).parent / "config" / "rules.yaml"


def load_rules_from_dict(config: dict[str, Any]) -> list[Rule]:
    if config.get("version") != SUPPORTED_CONFIG_VERSION:
        raise RuleConfigError(f"unsupported rules config version: {config.get('version')!r}")

    rules: list[Rule] = []
    seen: set[str] = set()
    for spec in config.get("rules", []):
        rule_id = spec.get("id")
        if not rule_id:
            raise RuleConfigError(f"rule without id: {spec!r}")
        if rule_id in seen:
            raise RuleConfigError(f"duplicate rule id: {rule_id}")
        seen.add(rule_id)

        if not spec.get("enabled", True):
            continue

        cls_name = spec.get("class")
        cls = RULE_CLASSES.get(cls_name or "")
        if cls is None:
            raise RuleConfigError(f"{rule_id}: unknown rule class {cls_name!r}")

        try:
            severity = Severity[str(spec.get("severity", "")).upper()]
        except KeyError as exc:
            raise RuleConfigError(f"{rule_id}: invalid severity {spec.get('severity')!r}") from exc

        rules.append(
            cls(
                rule_id=rule_id,
                severity=severity,
                version=int(spec.get("version", 1)),
                params=spec.get("params") or {},
            )
        )
    return rules


def load_rules(path: str | Path) -> list[Rule]:
    with Path(path).open(encoding="utf-8") as fh:
        return load_rules_from_dict(yaml.safe_load(fh) or {})
