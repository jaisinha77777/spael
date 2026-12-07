"""Predictor evaluation on SYNTHETIC traces: MAE, MAPE, interval coverage and width.

For each (trace variant, seed, predictor) the predictor is run online over the trace
at 1-second ticks. Every tick it forecasts ``horizon_s`` ahead, and the forecast is
scored against the realised rate at the target time. Ticks before ``warmup_s``, and
forecasts whose target lies past the end of the trace, are not scored.
"""

from __future__ import annotations

import math
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from core.config import make_run_id, write_run_metadata
from core.interfaces import Observation
from predictors import make_predictor
from workloads.generators import generate_trace, params_from_config


def obs_from_rate(t: float, rate: float) -> Observation:
    """Observation carrying only the input rate (other fields zero); used for offline eval."""
    return Observation(
        t=t, input_rate=rate, lag=0, p95_latency_ms=0.0, active_consumers=0, cpu_util=0.0
    )


def evaluate_on_trace(
    rates: np.ndarray,
    predictor_name: str,
    predictor_params: dict[str, Any],
    horizon_s: float,
    coverage: float,
    warmup_s: int,
    conformal_opts: dict[str, Any] | None = None,
) -> dict[str, float]:
    """Run one conformal-wrapped predictor over a 1 s trace and return its metrics."""
    h = int(round(horizon_s))
    pred = make_predictor(
        predictor_name,
        predictor_params,
        conformal={"horizon_s": horizon_s, "coverage": coverage, **(conformal_opts or {})},
    )
    n = len(rates)
    point = np.full(n, np.nan)
    lower = np.full(n, np.nan)
    upper = np.full(n, np.nan)
    calibrated = np.zeros(n, dtype=bool)
    for t in range(n):
        pred.update(obs_from_rate(float(t), float(rates[t])))
        f = pred.forecast(horizon_s)
        point[t], lower[t], upper[t] = f.point, f.lower, f.upper
        calibrated[t] = f.coverage is not None

    issue = np.arange(warmup_s, n - h)
    actual = rates[issue + h]
    err = point[issue] - actual
    nz = actual >= 1.0
    cal = issue[calibrated[issue]]
    cal_actual = rates[cal + h]
    covered = (lower[cal] <= cal_actual) & (cal_actual <= upper[cal])
    return {
        "mae": float(np.mean(np.abs(err))),
        "mape_pct": float(np.mean(np.abs(err[nz]) / actual[nz]) * 100) if nz.any() else math.nan,
        "coverage": float(np.mean(covered)) if len(cal) else math.nan,
        "mean_width": float(np.mean(upper[cal] - lower[cal])) if len(cal) else math.nan,
        "n_scored": int(len(issue)),
        "n_calibrated": int(len(cal)),
    }


def _job(args: tuple[dict[str, Any], dict[str, Any], int, dict[str, Any]]) -> list[dict[str, Any]]:
    variant, trace_cfg, seed, cfg = args
    params = params_from_config(trace_cfg, variant["type"], variant.get("overrides"))
    rates = generate_trace(variant["type"], params, seed)["rate"].to_numpy()
    rows = []
    for p in cfg["predictors"]:
        m = evaluate_on_trace(
            rates,
            p["name"],
            p.get("params", {}),
            horizon_s=cfg["horizon_s"],
            coverage=cfg["coverage"],
            warmup_s=cfg["warmup_s"],
            conformal_opts=cfg.get("conformal"),
        )
        rows.append({"trace": variant["name"], "seed": seed, "predictor": p["label"], **m})
    return rows


def run_evaluation(
    cfg: dict[str, Any], trace_cfg: dict[str, Any], out_root: str | Path, workers: int = 1
) -> Path:
    """Run the full evaluation grid and write ``per_run.csv`` + ``summary.csv`` + metadata."""
    seeds = list(range(cfg["seeds"]["start"], cfg["seeds"]["start"] + cfg["seeds"]["count"]))
    jobs = [(v, trace_cfg, s, cfg) for v in cfg["traces"] for s in seeds]
    if workers > 1:
        with ProcessPoolExecutor(max_workers=workers) as ex:
            results = list(ex.map(_job, jobs, chunksize=4))
    else:
        results = [_job(j) for j in jobs]
    df = pd.DataFrame([r for rows in results for r in rows])

    run_dir = Path(out_root) / make_run_id("predeval", seeds[0])
    write_run_metadata(
        run_dir, {"predictor_eval": cfg, "traces": trace_cfg}, seed=seeds[0], mode="predeval"
    )
    df.to_csv(run_dir / "per_run.csv", index=False)
    metric_cols = ["mae", "mape_pct", "coverage", "mean_width"]
    summary = (
        df.groupby(["trace", "predictor"], sort=False)[metric_cols]
        .agg(["mean", "std"])
        .round(4)
    )
    summary.columns = [f"{a}_{b}" for a, b in summary.columns]
    summary.insert(0, "n_seeds", df.groupby(["trace", "predictor"], sort=False).size())
    summary.to_csv(run_dir / "summary.csv")
    return run_dir
