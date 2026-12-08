"""Generate monitoring/grafana/dashboards/aas.json (the provisioned testbed dashboard).

Run ``uv run python scripts/build_grafana_dashboard.py`` after changing panels.
Colours follow the project palette (eval/plots.py); each panel has one y-axis.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

OUT = Path(__file__).resolve().parent.parent / "monitoring" / "grafana" / "dashboards" / "aas.json"
DS = {"type": "prometheus", "uid": "aas-prom"}
SEL = '{run=~"$run", policy=~"$policy"}'
BLUE, ORANGE, AQUA, YELLOW, MAGENTA, GREEN, VIOLET, RED = (
    "#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647")
GREY = "#8c8c8c"

_id = 0


def _next_id() -> int:
    global _id
    _id += 1
    return _id


def target(expr: str, legend: str, ref: str) -> dict[str, Any]:
    return {"datasource": DS, "expr": expr, "legendFormat": legend, "refId": ref,
            "interval": "1s"}


def color_override(name: str, color: str, dashed: bool = False, fill: int | None = None
                   ) -> dict[str, Any]:
    props: list[dict[str, Any]] = [{"id": "color", "value": {"mode": "fixed", "fixedColor": color}}]
    if dashed:
        props.append({"id": "custom.lineStyle", "value": {"fill": "dash", "dash": [6, 4]}})
        props.append({"id": "custom.lineWidth", "value": 1})
    if fill is not None:
        props.append({"id": "custom.fillOpacity", "value": fill})
    return {"matcher": {"id": "byRegexp", "options": f".*{name}.*"}, "properties": props}


def timeseries(title: str, desc: str, targets: list[dict[str, Any]], grid: dict[str, int],
               unit: str, overrides: list[dict[str, Any]], log: bool = False,
               step: bool = False, thresholds: list[tuple[float, str]] | None = None,
               ) -> dict[str, Any]:
    custom: dict[str, Any] = {"lineWidth": 2, "fillOpacity": 0, "showPoints": "never",
                              "spanNulls": False, "axisSoftMin": 0}
    if log:
        custom["scaleDistribution"] = {"type": "log", "log": 10}
        custom.pop("axisSoftMin")
    if step:
        custom["lineInterpolation"] = "stepAfter"
    if thresholds:
        custom["thresholdsStyle"] = {"mode": "dashed"}
    steps = [{"color": "transparent", "value": None}] + [
        {"color": c, "value": v} for v, c in (thresholds or [])]
    return {
        "id": _next_id(), "type": "timeseries", "title": title, "description": desc,
        "datasource": DS, "gridPos": grid, "targets": targets,
        "fieldConfig": {"defaults": {"unit": unit, "custom": custom,
                                     "thresholds": {"mode": "absolute", "steps": steps}},
                        "overrides": overrides},
        "options": {"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                    "tooltip": {"mode": "multi", "sort": "none"}},
    }


def stat(title: str, expr: str, grid: dict[str, int], unit: str, desc: str,
         thresholds: list[tuple[float | None, str]] | None = None, decimals: int = 0
         ) -> dict[str, Any]:
    steps = [{"color": c, "value": v} for v, c in (thresholds or [(None, "text")])]
    return {
        "id": _next_id(), "type": "stat", "title": title, "description": desc, "datasource": DS,
        "gridPos": grid, "targets": [target(expr, "{{policy}}", "A")],
        "fieldConfig": {"defaults": {"unit": unit, "decimals": decimals,
                                     "thresholds": {"mode": "absolute", "steps": steps},
                                     "color": {"mode": "thresholds"}}, "overrides": []},
        "options": {"colorMode": "value", "graphMode": "area", "textMode": "value_and_name",
                    "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False}},
    }


def build() -> dict[str, Any]:
    g = lambda x, y, w, h: {"x": x, "y": y, "w": w, "h": h}  # noqa: E731
    panels = [
        stat("Input rate", f"aas_input_rate{SEL}", g(0, 0, 5, 4), "short",
             "Events/s sent by the producer in the last second."),
        stat("Consumers (joined)", f"aas_active{SEL}", g(5, 0, 4, 4), "short",
             "Consumers holding a group membership."),
        stat("Lag", f"aas_lag{SEL}", g(9, 0, 5, 4), "short",
             "Consumer-group lag: high watermark minus committed offset, all partitions."),
        stat("p95 latency", f"aas_p95_ms{SEL}", g(14, 0, 5, 4), "ms",
             "p95 end-to-end latency of events completed in the last second. Red above SLO.",
             thresholds=[(None, GREEN), (500, RED)]),
        stat("SLO-violating seconds", f"sum_over_time(aas_slo_violation{SEL}[$__range])",
             g(19, 0, 5, 4), "s", "Seconds in the selected time range that violated the SLO "
             "(p95 > SLO, or no completions while lag > 0).",
             thresholds=[(None, GREEN), (1, YELLOW), (30, RED)]),
        timeseries(
            "Input rate and forecast",
            "Observed input rate and the controller's forecast for the lead time ahead "
            "(point and conformal interval). The forecast line is plotted at the time it "
            "was made, not at its target time.",
            [target(f"aas_input_rate{SEL}", "input rate · {{policy}}", "A"),
             target(f"aas_fc_point{SEL}", "forecast point · {{policy}}", "B"),
             target(f"aas_fc_upper{SEL}", "forecast upper · {{policy}}", "C"),
             target(f"aas_fc_lower{SEL}", "forecast lower · {{policy}}", "D")],
            g(0, 4, 12, 9), "short",
            [color_override("input rate", GREY), color_override("forecast point", BLUE),
             color_override("forecast upper", BLUE, dashed=True),
             color_override("forecast lower", BLUE, dashed=True)]),
        timeseries(
            "Consumers",
            "Joined consumers, consumers still starting, and the policy's target. The "
            "dashed line is the partition count P.",
            [target(f"aas_active{SEL}", "joined · {{policy}}", "A"),
             target(f"aas_starting{SEL}", "starting · {{policy}}", "B"),
             target(f"aas_target{SEL}", "target · {{policy}}", "C"),
             target(f"aas_partitions{SEL}", "P (partitions)", "D")],
            g(12, 4, 12, 9), "short",
            [color_override("joined", BLUE), color_override("starting", YELLOW),
             color_override("target", ORANGE, dashed=True),
             color_override("partitions", GREY, dashed=True)], step=True),
        timeseries(
            "Consumer lag",
            "Events produced but not yet committed by the group.",
            [target(f"aas_lag{SEL}", "lag · {{policy}}", "A")],
            g(0, 13, 12, 9), "short", [color_override("lag", VIOLET, fill=15)]),
        timeseries(
            "End-to-end latency (log scale)",
            "Per-second latency quantiles of completed events. Dashed red line: 500 ms SLO "
            "on p95.",
            [target(f"aas_p50_ms{SEL}", "p50 · {{policy}}", "A"),
             target(f"aas_p95_ms{SEL}", "p95 · {{policy}}", "B"),
             target(f"aas_p99_ms{SEL}", "p99 · {{policy}}", "C")],
            g(12, 13, 12, 9), "ms",
            [color_override("p50", AQUA), color_override("p95", MAGENTA),
             color_override("p99", VIOLET)], log=True, thresholds=[(500, RED)]),
        timeseries(
            "SLO violation",
            "1 when the second violated the SLO.",
            [target(f"aas_slo_violation{SEL}", "violation · {{policy}}", "A")],
            g(0, 22, 8, 6), "short", [color_override("violation", RED, fill=40)], step=True),
        timeseries(
            "Consumer CPU",
            "Summed CPU of consumer processes (100% = one logical core).",
            [target(f"aas_cpu_pct{SEL}", "cpu · {{policy}}", "A")],
            g(8, 22, 8, 6), "percent", [color_override("cpu", GREEN)]),
        timeseries(
            "Consumer memory",
            "Summed resident memory of consumer processes.",
            [target(f"aas_mem_mb{SEL}", "memory · {{policy}}", "A")],
            g(16, 22, 8, 6), "decmbytes", [color_override("memory", GREEN)]),
    ]
    var = lambda name, q, label: {  # noqa: E731
        "name": name, "label": label, "type": "query", "datasource": DS,
        "query": {"query": q, "refId": name}, "definition": q, "refresh": 2,
        "includeAll": True, "multi": True, "current": {"text": "All", "value": "$__all"},
        "sort": 2}
    return {
        "uid": "aas-testbed", "title": "Kafka autoscaling testbed (SYNTHETIC load)",
        "description": "Live per-second metrics from `aas testbed run`. All workloads are "
                       "synthetic traces. The values are the ones logged to timeseries.parquet.",
        "tags": ["kafka", "autoscaling", "synthetic"], "timezone": "browser",
        "schemaVersion": 39, "version": 1, "editable": True, "graphTooltip": 1,
        "refresh": "2s", "time": {"from": "now-15m", "to": "now"},
        "templating": {"list": [
            var("run", "label_values(aas_input_rate, run)", "Run"),
            var("policy", 'label_values(aas_input_rate{run=~"$run"}, policy)', "Policy")]},
        "panels": panels,
    }


if __name__ == "__main__":
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(build(), indent=2), encoding="utf-8")
    print(f"wrote {OUT}")
