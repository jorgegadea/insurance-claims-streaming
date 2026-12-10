"""Dashboard as code: python observability/grafana/build_dashboard.py > .../pipeline.json

Panels follow the runbook's alerts (docs/runbook.md): job health -> freshness -> data health.
"""

from __future__ import annotations

import json
import sys
from typing import Any

DS = {"type": "prometheus", "uid": "prometheus"}
M = "flink_taskmanager_job_task_operator_"
_next_id = iter(range(1, 100))


def target(expr: str, legend: str = "", instant: bool = False) -> dict[str, Any]:
    return {"datasource": DS, "expr": expr, "legendFormat": legend, "refId": "A",
            "instant": instant, "range": not instant}  # fmt: skip


def panel(kind: str, title: str, grid: tuple[int, int, int, int], targets: list[dict[str, Any]],
          unit: str = "short", desc: str = "", **opts: Any) -> dict[str, Any]:  # fmt: skip
    x, y, w, h = grid
    p: dict[str, Any] = {
        "id": next(_next_id), "type": kind, "title": title, "description": desc,
        "datasource": DS, "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": targets,
        "fieldConfig": {"defaults": {"unit": unit}, "overrides": []},
    }  # fmt: skip
    p.update(opts)
    return p


def stat(title: str, expr: str, grid: tuple[int, int, int, int], unit: str = "short",
         thresholds: list[tuple[float | None, str]] | None = None, desc: str = "") -> dict[str, Any]:  # fmt: skip
    p = panel("stat", title, grid, [target(expr, instant=True)], unit, desc,
              options={"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "background",
                       "graphMode": "none", "textMode": "value"})  # fmt: skip
    steps = [{"color": c, "value": v} for v, c in (thresholds or [(None, "blue")])]
    p["fieldConfig"]["defaults"]["thresholds"] = {"mode": "absolute", "steps": steps}
    return p


def bars(title: str, expr: str, legend: str, grid: tuple[int, int, int, int], desc: str = "") -> dict[str, Any]:  # fmt: skip
    p = panel("bargauge", title, grid, [target(expr, legend, instant=True)], desc=desc,
              options={"orientation": "horizontal", "displayMode": "basic", "showUnfilled": True,
                       "reduceOptions": {"calcs": ["lastNotNull"]}})  # fmt: skip
    p["fieldConfig"]["defaults"]["color"] = {"mode": "palette-classic"}
    return p


def series(title: str, exprs: list[tuple[str, str]], grid: tuple[int, int, int, int],
           unit: str = "short", desc: str = "") -> dict[str, Any]:  # fmt: skip
    ts = [target(e, legend) | {"refId": chr(65 + i)} for i, (e, legend) in enumerate(exprs)]
    return panel("timeseries", title, grid, ts, unit, desc)


GREEN_RED = [(None, "red"), (1, "green")]
ZERO_GOOD = [(None, "green"), (1, "red")]

panels = [
    # --- job health -------------------------------------------------------------------
    stat("Job running", "max(flink_jobmanager_numRunningJobs) or vector(0)", (0, 0, 4, 4),
         thresholds=GREEN_RED),
    stat("Restarts", "max(flink_jobmanager_job_numRestarts) or vector(0)", (4, 0, 4, 4),
         thresholds=ZERO_GOOD, desc="Since the job (re)started. Alert: ClaimsJobRestarting"),
    stat("Checkpoints completed", "max(flink_jobmanager_job_numberOfCompletedCheckpoints)",
         (8, 0, 4, 4)),
    stat("Checkpoints failed", "max(flink_jobmanager_job_numberOfFailedCheckpoints) or vector(0)",
         (12, 0, 4, 4), thresholds=[(None, "green"), (2, "red")],
         desc="Failed checkpoints = Kafka transactions not committed = outputs stall"),
    stat("Records parsed", f"sum({M}parsed_records)", (16, 0, 4, 4)),
    stat("Duplicates dropped", f"sum({M}duplicates_dropped) or vector(0)", (20, 0, 4, 4)),
    # --- freshness --------------------------------------------------------------------
    series("Throughput (records/s)", [
        (f"sum(rate({M}parsed_records[1m]))", "parsed"),
        (f"sum(rate({M}decisions_total[1m]))", "evaluated"),
        (f"sum(rate({M}dlq_stage_dlq_reason_dlq_records[1m])) or vector(0)", "dlq"),
    ], (0, 4, 12, 8), "reqps"),
    series("Consumer lag on insurance.events.raw", [
        (f"sum({M}pendingRecords)", "pending records"),
        (f"max({M}KafkaSourceReader_KafkaConsumer_records_lag_max)", "max lag per partition"),
    ], (12, 4, 12, 8), desc="Alert: ConsumerLagHigh"),
    # --- data health ------------------------------------------------------------------
    bars("Decisions", f"sum by (decision) ({M}decision_decisions)", "{{decision}}", (0, 12, 8, 8)),
    bars("Alerts by rule", f"sum by (rule_id) ({M}rule_id_rule_hits)", "{{rule_id}}",
         (8, 12, 8, 8), desc="Alert: RuleHitRateAnomaly (3x baseline)"),
    bars("DLQ by reason", f"sum by (dlq_stage, dlq_reason) ({M}dlq_stage_dlq_reason_dlq_records)",
         "{{dlq_stage}} / {{dlq_reason}}", (16, 12, 8, 8), desc="Alert: DlqRateHigh (> 1%)"),
    # --- internals --------------------------------------------------------------------
    series("Checkpoint duration", [
        ("max(flink_jobmanager_job_lastCheckpointDuration)", "last checkpoint"),
    ], (0, 20, 8, 8), "ms", desc="Outputs become visible (read_committed) on checkpoint"),
    series("Backpressure (max per task)", [
        ("max by (task_name) (flink_taskmanager_job_task_backPressuredTimeMsPerSecond)", "{{task_name}}"),
    ], (8, 20, 8, 8), "ms", desc="ms/s backpressured. Alert: BackpressureSustained"),
    series("Event-time watermark (source, min over partitions)", [
        (f'min({M}currentOutputWatermark{{operator_name="Source:_raw_events_1_"}}) > 0', "watermark"),
    ], (16, 20, 8, 8), "dateTimeAsIso", desc="Business time the job has reached"),
    panel("table", "Firing alerts (Prometheus rules, see docs/runbook.md)", (0, 28, 24, 6),
          [target('count by (alertname, severity) (ALERTS{alertstate="firing"})', instant=True)
           | {"format": "table"}],
          options={"showHeader": True},
          transformations=[{"id": "organize", "options": {"excludeByName": {"Time": True}}}]),
]  # fmt: skip

dashboard = {
    "uid": "claims-pipeline",
    "title": "Insurance claims pipeline",
    "tags": ["flink", "kafka", "claims"],
    "timezone": "utc",
    "refresh": "10s",
    "time": {"from": "now-30m", "to": "now"},
    "schemaVersion": 41,
    "panels": panels,
}

json.dump(dashboard, sys.stdout, indent=2)
sys.stdout.write("\n")
