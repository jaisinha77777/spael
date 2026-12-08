"""Run simulator experiments from a YAML config and save everything to ``results/<run_id>/``.

Config layout (see ``configs/sim_burst.yaml``)::

    extends: base.yaml
    trace: {type: burst, seed: 1, overrides: {...}}   # params merged over configs/traces.yaml
    policies:
      - {name: static_base, kind: static, n: base}      # n: int | base | peak

Each policy gets its own subfolder with ``timeseries.parquet``, ``events.json`` and
``summary.json``. The run folder also holds ``config.yaml``, ``meta.json`` (git hash),
``summary.csv`` across policies, and the comparison figure.
"""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any

import pandas as pd

from core.config import (
    REPO_ROOT,
    apply_calibration,
    load_config,
    make_run_id,
    write_run_metadata,
)
from core.control import ControlLoop
from core.interfaces import Policy, Predictor
from eval.metrics import run_metrics
from eval.plots import plot_policy_comparison
from policies.predictive import PredictivePointPolicy
from policies.proposed import ProposedConfig, ProposedPolicy
from policies.reactive import ReactivePolicy
from policies.static import StaticPolicy
from predictors import make_predictor
from sim.engine import SimConfig, SimResult, Simulator, effective_capacity
from workloads.generators import TraceParams, generate_trace, params_from_config


def consumers_for_rate(rate: float, partitions: int, c: float) -> int:
    """Smallest N whose range-assignment effective capacity covers ``rate`` (capped at P)."""
    for n in range(1, partitions + 1):
        if effective_capacity(partitions, n, c) >= rate:
            return n
    return partitions


def build_policy(
    spec: dict[str, Any], cfg: dict[str, Any], tp: TraceParams
) -> tuple[Policy, Predictor | None, float]:
    """Return ``(policy, predictor, horizon_s)`` for one policy spec."""
    P, c = cfg["kafka"]["partitions"], cfg["consumer"]["capacity_eps"]  # noqa: N806
    cons, ctl = cfg["consumer"], cfg["controller"]
    n_min = cons["n_min"]
    n0 = consumers_for_rate(tp.base_rate, P, c)
    kind = spec["kind"]
    if kind == "static":
        n = spec["n"]
        if n == "base":
            n = n0
        elif n == "peak":
            n = consumers_for_rate(tp.peak_rate, P, c)
        return StaticPolicy(int(n), P, n_min), None, 0.0
    if kind == "reactive":
        params = {**cfg.get("reactive", {}), **spec.get("params", {})}
        pol = ReactivePolicy(P, n_min, n0, cfg["slo"]["p95_latency_ms"], **params)
        return pol, None, 0.0

    lead = cons["startup_delay_s"] + cons["rebalance_delay_s"] + ctl["decision_interval_s"]
    if kind == "predictive_point":
        predictor = _make_predictor(cfg, lead)
        return PredictivePointPolicy(P, n_min, c, lead), predictor, lead
    if kind == "proposed":
        pc = ProposedConfig(
            partitions=P, capacity_eps=c, n_min=n_min,
            decision_interval_s=ctl["decision_interval_s"],
            startup_delay_s=cons["startup_delay_s"], rebalance_delay_s=cons["rebalance_delay_s"],
            drain_window_s=ctl["drain_window_s"], hysteresis_k=ctl["hysteresis_k"],
            alpha=ctl["cost"]["alpha"], beta=ctl["cost"]["beta"], gamma=ctl["cost"]["gamma"],
            lag_tolerance_s=ctl.get("lag_tolerance_s", 0.1),
            **spec.get("switches", {}),
        )
        pol = ProposedPolicy(pc, n0)
        return pol, _make_predictor(cfg, pol.horizon_s), pol.horizon_s
    raise ValueError(f"Unknown policy kind {kind!r}")


def _make_predictor(cfg: dict[str, Any], horizon_s: float) -> Predictor:
    """Conformal-wrapped predictor from ``cfg['predictor']``, calibrated at ``horizon_s``."""
    p = cfg["predictor"]
    return make_predictor(
        p["name"], p.get("params", {}),
        conformal={"horizon_s": horizon_s, "coverage": cfg["controller"]["coverage"],
                   **p.get("conformal", {})},
    )


def run_one(
    cfg: dict[str, Any], tp: TraceParams, kind: str, seed: int, spec: dict[str, Any]
) -> tuple[SimResult, dict[str, Any]]:
    """Simulate one (trace, seed, policy) and return the result and its metrics."""
    rates = generate_trace(kind, tp, seed)["rate"].to_numpy()
    policy, predictor, horizon = build_policy(spec, cfg, tp)
    sim_cfg = SimConfig.from_config(cfg)
    # Every dynamic policy starts sized for the base rate; static policies at their own N.
    n0 = (
        policy.n if isinstance(policy, StaticPolicy)
        else consumers_for_rate(tp.base_rate, sim_cfg.partitions, sim_cfg.capacity_eps)
    )
    sim_cfg = SimConfig(**{**sim_cfg.__dict__, "n_initial": n0})
    loop = ControlLoop(policy, predictor, cfg["controller"]["decision_interval_s"], horizon)
    res = Simulator(sim_cfg, rates, loop, seed=seed).run()
    res.events.extend(getattr(policy, "events", []))  # e.g. PARTITION_CAP_HIT
    res.events.sort(key=lambda e: e["t"])
    metrics = run_metrics(
        res,
        warmup_s=cfg["run"]["warmup_s"],
        partitions=cfg["kafka"]["partitions"],
        recovery_lag_threshold=cfg["consumer"]["capacity_eps"] * cfg["slo"]["p95_latency_ms"]
        / 1000.0,
        horizon_s=horizon if predictor is not None else None,
        cap_hits=getattr(policy, "cap_hits", 0),
    )
    return res, metrics


def resolve_trace_params(cfg: dict[str, Any], tr: dict[str, Any]) -> TraceParams:
    """Trace params from ``configs/traces.yaml`` + overrides, with optional relative sizing.

    ``tr['relative'] = {base: 0.1, peak: 0.9}`` sets ``base_rate`` and ``peak_rate`` as
    fractions of ``C_max = P · c``, using the (calibrated) ``c`` in ``cfg``, as
    PREREGISTRATION section 2 specifies.
    """
    trace_cfg = load_config(REPO_ROOT / "configs" / "traces.yaml")
    overrides = dict(tr.get("overrides") or {})
    rel = tr.get("relative")
    if rel:
        c_max = cfg["kafka"]["partitions"] * cfg["consumer"]["capacity_eps"]
        overrides["base_rate"] = rel["base"] * c_max
        overrides["peak_rate"] = rel["peak"] * c_max
    return params_from_config(trace_cfg, tr["type"], overrides)


def run_experiment(config_path: str | Path, out_root: str | Path = "results") -> Path:
    """Run every policy in the config on its trace; write all outputs; return the run dir."""
    cfg = apply_calibration(load_config(config_path))
    tr = cfg["trace"]
    seed = int(tr.get("seed", cfg["run"]["seed"]))
    tp = resolve_trace_params(cfg, tr)
    name = Path(config_path).stem
    run_dir = Path(out_root) / make_run_id(name, seed)
    write_run_metadata(run_dir, {**cfg, "resolved_trace_params": tp.__dict__}, seed, mode="sim")

    series, rows = {}, []
    for spec in cfg["policies"]:
        res, m = run_one(cfg, tp, tr["type"], seed, spec)
        pdir = run_dir / spec["name"]
        pdir.mkdir()
        res.timeseries.to_parquet(pdir / "timeseries.parquet", index=False)
        (pdir / "events.json").write_text(json.dumps(res.events, indent=1), encoding="utf-8")
        clean = {k: (None if isinstance(v, float) and math.isnan(v) else v) for k, v in m.items()}
        (pdir / "summary.json").write_text(json.dumps(clean, indent=2), encoding="utf-8")
        series[spec["name"]] = res.timeseries
        rows.append({"policy": spec["name"], **m})
    pd.DataFrame(rows).to_csv(run_dir / "summary.csv", index=False)
    main = {k: v for k, v in series.items() if not k.startswith("abl_")}
    abl = {k: v for k, v in series.items() if k.startswith("abl_") or k == "proposed"}
    figures = [("comparison.png", main, "policies")]
    if len(abl) > 1:
        figures.append(("ablations.png", abl, "proposed vs ablations"))
    for fname, group, what in figures:
        plot_policy_comparison(
            group,
            run_dir / fname,
            title=f"{name} ({what}): {tr['type']} trace, seed {seed}, one run (not an aggregate)",
            slo_ms=cfg["slo"]["p95_latency_ms"],
            partitions=cfg["kafka"]["partitions"],
            source=str(run_dir.as_posix()),
        )
    return run_dir
