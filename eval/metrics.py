"""Per-run metrics, as defined in eval/PREREGISTRATION.md section 2-3.

The evaluation window is ``t >= warmup_s`` up to the end of the simulated drain tail.
The simulator already ends the drain at "lag reaches 0 or 120 s after the trace",
so the window is identical across policies for a given trace.
"""

from __future__ import annotations

import math
from typing import Any

import numpy as np
import pandas as pd

from sim.engine import SimResult, weighted_quantile


def backlog_episodes(lag: np.ndarray, threshold: float) -> list[tuple[int, int]]:
    """Maximal ``[start, end)`` index intervals where ``lag > threshold``."""
    above = lag > threshold
    out, start = [], None
    for i, a in enumerate(above):
        if a and start is None:
            start = i
        elif not a and start is not None:
            out.append((start, i))
            start = None
    if start is not None:
        out.append((start, len(lag)))
    return out


def forecast_scores(ts: pd.DataFrame, horizon_s: float) -> dict[str, float]:
    """Score forecasts issued at decision rows against the input rate ``horizon_s`` later.

    A row's forecast is issued at the end of second ``t`` (time t + 1) for time
    ``t + 1 + H``, which is the rate observed in second ``t + H``. Only rows where
    the forecast changed (i.e. decision rows) are scored.
    """
    if "fc_point" not in ts or ts["fc_point"].isna().all():
        return {"forecast_mae": math.nan, "forecast_coverage": math.nan}
    h = int(round(horizon_s))
    rate = ts["input_rate"].to_numpy()
    pt, lo, up = (ts[c].to_numpy() for c in ("fc_point", "fc_lower", "fc_upper"))
    changed = np.r_[True, (np.diff(pt) != 0) | (np.diff(lo) != 0) | (np.diff(up) != 0)]
    idx = np.where(changed & ~np.isnan(pt))[0]
    idx = idx[idx + h < len(rate)]
    if not len(idx):
        return {"forecast_mae": math.nan, "forecast_coverage": math.nan}
    actual = rate[idx + h]
    has_iv = up[idx] > lo[idx]
    cov = (
        float(np.mean((lo[idx][has_iv] <= actual[has_iv]) & (actual[has_iv] <= up[idx][has_iv])))
        if has_iv.any() else math.nan
    )
    return {"forecast_mae": float(np.mean(np.abs(pt[idx] - actual))), "forecast_coverage": cov}


def run_metrics(
    res: SimResult,
    warmup_s: int,
    partitions: int,
    recovery_lag_threshold: float,
    horizon_s: float | None = None,
    cap_hits: int = 0,
) -> dict[str, Any]:
    """Compute every per-run metric for one simulator run."""
    ts = res.timeseries
    w = ts[ts.t >= warmup_s]
    sel = res.latency_second >= warmup_s
    lat, wt = res.latencies_ms[sel], res.latency_weights[sel]
    episodes = backlog_episodes(w["lag"].to_numpy(), recovery_lag_threshold)
    durations = [e - s for s, e in episodes]
    ev = [e for e in res.events if e["t"] >= warmup_s]
    m: dict[str, Any] = {
        "eval_seconds": int(len(w)),
        "slo_violation_s": int(w["slo_violation"].sum()),
        "slo_violation_rate": float(w["slo_violation"].mean()) if len(w) else math.nan,
        "consumer_seconds": float(w["consumer_s"].sum()),
        "latency_mean_ms": float(np.average(lat, weights=wt)) if len(lat) else math.nan,
        "latency_p50_ms": weighted_quantile(lat, wt, 0.50),
        "latency_p95_ms": weighted_quantile(lat, wt, 0.95),
        "latency_p99_ms": weighted_quantile(lat, wt, 0.99),
        "throughput_mean_eps": float(w["processed"].mean()),
        "lag_max": float(w["lag"].max()),
        "lag_auc": float(w["lag"].sum()),
        "backlog_episodes": len(episodes),
        "recovery_time_max_s": float(max(durations)) if durations else 0.0,
        "recovery_time_mean_s": float(np.mean(durations)) if durations else 0.0,
        "scaling_actions": sum(e["kind"] in ("scale_up", "scale_down") for e in ev),
        "rebalances": sum(e["kind"] == "rebalance" for e in ev),
        "rebalance_pause_s": float(w["stall_s"].sum()),
        "max_target": int(ts["target"].max()),
        "n_le_p_always": bool(ts["target"].max() <= partitions),
        "partition_cap_hits": int(cap_hits),
    }
    if horizon_s is not None:
        m.update(forecast_scores(ts, horizon_s))
    return m
