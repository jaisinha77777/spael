"""Optional Prometheus exporter for live testbed runs (scraped by the Grafana stack).

The run loop calls :meth:`Exporter.publish` once per second with the same row it stores
in ``timeseries.parquet``, so the dashboard shows exactly the logged values. If the port
is busy, or ``prometheus_client`` is missing, exporting is skipped with a warning; the
run itself never depends on it.
"""

from __future__ import annotations

import math
import sys
from typing import Any

GAUGES = {
    "input_rate": "Producer input rate (events/s)",
    "processed": "Events completed in the last second",
    "lag": "Consumer-group lag (events)",
    "p50_ms": "p50 end-to-end latency in the last second (ms)",
    "p95_ms": "p95 end-to-end latency in the last second (ms)",
    "p99_ms": "p99 end-to-end latency in the last second (ms)",
    "active": "Consumers that have joined the group",
    "starting": "Consumers started but not yet joined",
    "target": "Target consumer count from the policy",
    "slo_violation": "1 if this second violated the SLO",
    "fc_point": "Rate forecast at the lead time (point)",
    "fc_lower": "Rate forecast lower bound",
    "fc_upper": "Rate forecast upper bound",
    "cpu_pct": "Summed consumer CPU (%)",
    "mem_mb": "Summed consumer RSS (MB)",
}


class Exporter:
    """Publishes per-second testbed metrics as Prometheus gauges labelled run/policy."""

    def __init__(self, port: int, run: str, policy: str, partitions: int, slo_ms: float) -> None:
        self.enabled = False
        try:
            from prometheus_client import REGISTRY, Gauge, start_http_server
        except ImportError:
            print("[exporter] prometheus_client not installed; live metrics off", file=sys.stderr)
            return
        global _GAUGES, _SERVER_PORT
        if _SERVER_PORT is None:
            try:
                start_http_server(port, addr="0.0.0.0")
                _SERVER_PORT = port
            except OSError as e:
                print(f"[exporter] port {port} unavailable ({e}); live metrics off",
                      file=sys.stderr)
                return
        if not _GAUGES:
            for name, doc in GAUGES.items():
                _GAUGES[name] = Gauge(f"aas_{name}", doc, ["run", "policy"], registry=REGISTRY)
            _GAUGES["partitions"] = Gauge("aas_partitions", "Partitions P", ["run", "policy"])
            _GAUGES["slo_ms"] = Gauge("aas_slo_ms", "SLO threshold (ms)", ["run", "policy"])
        self.labels = {"run": run, "policy": policy}
        _GAUGES["partitions"].labels(**self.labels).set(partitions)
        _GAUGES["slo_ms"].labels(**self.labels).set(slo_ms)
        self.enabled = True

    def publish(self, row: dict[str, Any]) -> None:
        """Set every gauge from one per-second timeseries row (NaN values are skipped)."""
        if not self.enabled:
            return
        for name in GAUGES:
            v = row.get(name)
            if v is None:
                continue
            v = float(v)
            if not math.isnan(v):
                _GAUGES[name].labels(**self.labels).set(v)


_GAUGES: dict[str, Any] = {}
_SERVER_PORT: int | None = None
