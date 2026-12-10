"""Check that what the dashboards show is true: Prometheus counters vs the ground truth.

    python -m tools.verify_metrics --labels /data/run/labels.jsonl --summary /data/run/summary.json

Observability that is not tested drifts: a renamed metric or a counter in the wrong place
leaves a dashboard silently showing zeros. This runs in CI after the demo.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.parse
import urllib.request
from collections import Counter
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from tools.verify_run import DLQ_REASON, MAX_PENDING

M = "flink_taskmanager_job_task_operator_"


def query(prom: str, expr: str) -> list[dict[str, Any]]:
    url = f"{prom.rstrip('/')}/api/v1/query?" + urllib.parse.urlencode({"query": expr})
    with urllib.request.urlopen(url, timeout=10) as r:
        result: list[dict[str, Any]] = json.loads(r.read())["data"]["result"]
        return result


def scalar(prom: str, expr: str) -> float:
    res = query(prom, expr)
    return float(res[0]["value"][1]) if res else 0.0


def by_label(prom: str, expr: str, label: str) -> dict[str, int]:
    return {r["metric"].get(label, ""): round(float(r["value"][1])) for r in query(prom, expr)}


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--prometheus", default="http://prometheus:9090")
    p.add_argument("--labels", type=Path, required=True)
    p.add_argument("--summary", type=Path, required=True)
    p.add_argument("--timeout", type=float, default=120)
    a = p.parse_args(argv)

    summary = Counter(json.loads(a.summary.read_text(encoding="utf-8")))
    labels = [json.loads(x) for x in a.labels.read_text(encoding="utf-8").splitlines()]
    malformed = [r for r in labels if "fault:malformed" in r["labels"]]
    expected_parsed = summary["emissions"] - summary["fault:malformed"]
    expected_valid = expected_parsed - summary["fault:duplicate"]

    # metrics are scraped every 5 s and Python counters flush per bundle: wait until settled
    deadline = time.monotonic() + a.timeout
    while scalar(a.prometheus, f"sum({M}parsed_records)") < expected_parsed:
        if time.monotonic() > deadline:
            break
        time.sleep(5)
    time.sleep(10)

    results: list[tuple[bool, str]] = []

    def check(ok: bool, msg: str) -> None:
        results.append((ok, msg))

    running = scalar(a.prometheus, "max(flink_jobmanager_numRunningJobs)")
    check(running >= 1, f"job running: {running:.0f}")

    parsed = scalar(a.prometheus, f"sum({M}parsed_records)")
    check(
        parsed == expected_parsed,
        f"parsed_records {parsed:.0f} = emissions - malformed {expected_parsed}",
    )

    dups = scalar(a.prometheus, f"sum({M}duplicates_dropped)")
    check(
        dups == summary["fault:duplicate"],
        f"duplicates_dropped {dups:.0f} = injected {summary['fault:duplicate']}",
    )

    dlq = by_label(
        a.prometheus, f"sum by (dlq_reason) ({M}dlq_stage_dlq_reason_dlq_records)", "dlq_reason"
    )
    want = Counter(DLQ_REASON[r["labels"][-1].rsplit(":", 1)[-1]] for r in malformed)
    dlq = {k: v for k, v in dlq.items() if v}
    check(dlq == dict(want), f"dlq_records by reason {dlq} = ground truth {dict(want)}")
    dlq_total = scalar(a.prometheus, f"sum({M}dlq_records_total)")  # what CloudWatch alarms on
    check(
        dlq_total == sum(want.values()),
        f"dlq_records_total {dlq_total:.0f} = sum by reason {sum(want.values())}",
    )

    decided = scalar(a.prometheus, f"sum({M}decisions_total)")
    check(
        0 <= expected_valid - decided <= MAX_PENDING,
        f"decisions_total {decided:.0f} ~ valid events {expected_valid} (rest buffered)",
    )

    decisions = by_label(a.prometheus, f"sum by (decision) ({M}decision_decisions)", "decision")
    alerts = decisions.get("flag", 0) + decisions.get("reject", 0)
    alert_records = scalar(a.prometheus, f"sum({M}rule_hits_total)")
    check(
        alert_records == alerts,
        f"alert records {alert_records:.0f} = flag+reject decisions {alerts}",
    )

    hits = by_label(a.prometheus, f"sum by (rule_id) ({M}rule_id_rule_hits)", "rule_id")
    expected_hits = Counter(rule for r in labels if "fault:duplicate" not in r["labels"]
                            for rule in r["expected_rules"])  # fmt: skip
    short = {
        rule: (hits.get(rule, 0), n) for rule, n in expected_hits.items() if hits.get(rule, 0) < n
    }
    check(not short, f"rule_hits cover every injected fraud per rule {dict(hits)}")

    # current rule state (/api/v1/alerts), not the ALERTS series: an instant query on ALERTS
    # can return a stale "firing" sample for up to 5 min of lookback
    with urllib.request.urlopen(f"{a.prometheus.rstrip('/')}/api/v1/alerts", timeout=10) as r:
        active = json.loads(r.read())["data"]["alerts"]
    firing = [
        x["labels"]["alertname"]
        for x in active
        if x["state"] == "firing" and x["labels"].get("severity") == "page"
    ]
    check(not firing, f"no paging alerts firing {firing}")

    print("== metrics vs ground truth ==")
    for ok, msg in results:
        print(f"  [{'ok' if ok else 'FAIL'}] {msg}")
    failed = sum(not ok for ok, _ in results)
    print("OK" if not failed else f"{failed} check(s) failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
