"""Capacity and delay calibration on the real Kafka testbed (Mode B).

Steps (all values are measured; nothing is assumed):

1. **Per-consumer capacity ``c`` and linearity.** For each N in ``saturation_n``, a fresh
   topic is pre-filled with a backlog in *every* partition, N consumers drain it, and the
   completed events/s are averaged over ``measure_s``. With every partition backlogged
   every consumer is busy, so this measures ``N · c``. ``c`` is fitted through the origin,
   and the R² checks linearity.
2. **Sustainable rate per N (useful-sizes test).** For each N in ``sustain_n``, a
   steady, uniform input steps through rates at fixed fractions of the
   range-assignment prediction ``c · P / ceil(P/N)``. A level is *sustainable* if, over
   its last ``eval_s`` seconds, lag does not grow (slope < 2% of the rate) and the median
   per-second p95 is ≤ SLO. The pass/fail pattern is compared with both the range model
   and the naive ``N · c`` model.
3. **Delays.** Under steady load below capacity, a sequence of scale actions is applied.
   Measured: spawn→ready (process + client start = the simulator's startup delay),
   spawn→first assignment, and each rebalance stall (first revoke → all re-assigned).
4. **Base latency.** Median per-second p50 outside rebalances, minus the processing cost.

Results go to ``calibration/results.json`` (read by :func:`core.config.apply_calibration`)
and to ``results/<run_id>/`` together with raw data and figures.
"""

from __future__ import annotations

import datetime as dt
import json
import math
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from core.capacity import effective_capacity
from core.config import REPO_ROOT, git_commit, load_config, make_run_id, write_run_metadata
from testbed.common import DEFAULT_BOOTSTRAP, calibrate_work_iterations, hist_quantile
from testbed.infra import (
    Collector,
    LagReader,
    Scaler,
    create_topic,
    rebalance_episodes,
    startup_delays,
)


def _log(msg: str) -> None:
    print(f"[calibrate {time.strftime('%H:%M:%S')}] {msg}", flush=True)


def cost_args(consumer_cfg: dict[str, Any]) -> list[str]:
    """Consumer CLI arguments for the configured processing cost."""
    return ["--cost-mode", consumer_cfg.get("cost_mode", "sleep"),
            "--cost-ms", str(consumer_cfg["processing_cost_ms"]),
            "--iters", str(int(consumer_cfg.get("work_iterations") or 0))]


def _new_topic(bootstrap: str, P: int) -> tuple[str, str]:  # noqa: N803
    tag = uuid.uuid4().hex[:8]
    topic = f"aas-cal-{tag}"
    create_topic(bootstrap, topic, P)
    return topic, topic + "-g"


def _wait_joined(scaler: Scaler, col: Collector, n: int, timeout: float = 90) -> float:
    t = time.time()
    while time.time() - t < timeout:
        scaler.update_from_events(col.events_snapshot())
        if scaler.counts()[0] >= n:
            return time.time() - t
        time.sleep(0.1)
    raise RuntimeError(f"{n} consumers did not join within {timeout}s")


def _scaler(bootstrap: str, topic: str, group: str, cost: list[str], col: Collector,
            log_dir: Path) -> Scaler:
    log_dir.mkdir(parents=True, exist_ok=True)
    return Scaler(["--bootstrap", bootstrap, "--topic", topic, "--group", group, *cost,
                   "--port", str(col.port)], log_dir)


def measure_saturation(
    n: int, P: int, cost: list[str], bootstrap: str, settle_s: float,  # noqa: N803
    measure_s: float, c_guess: float, log_dir: Path,
) -> dict[str, Any]:
    """Throughput of N consumers draining a backlog present in every partition."""
    topic, group = _new_topic(bootstrap, P)
    backlog = int(min(n, P) * c_guess * 1.5 * (settle_s + measure_s + 30))
    t = time.time()
    subprocess.run([sys.executable, "-m", "testbed.producer", "--bootstrap", bootstrap,
                    "--topic", topic, "--partitions", str(P), "--prefill", str(backlog)],
                   check=True, cwd=REPO_ROOT)
    prefill_s = time.time() - t
    col = Collector()
    sc = _scaler(bootstrap, topic, group, cost, col, log_dir / f"sat_n{n}")
    lr = LagReader(bootstrap, topic, group, P)
    try:
        sc.spawn(n)
        join_s = _wait_joined(sc, col, min(n, P))
        time.sleep(settle_s)
        s0 = int(time.time()) + 1
        time.sleep(measure_s + 1.5)
        secs = list(range(s0, s0 + int(measure_s)))
        per_sec = [col.second(s)[1] for s in secs]
        with col.lock:
            per_cons: dict[int, float] = {}
            for (cid, s), v in col.per_consumer.items():
                if s in secs:
                    per_cons[cid] = per_cons.get(cid, 0.0) + v / len(secs)
        lag_end = lr.lag()
    finally:
        sc.shutdown()
        lr.close()
        col.close()
    return {"n": n, "throughput_eps": float(np.mean(per_sec)),
            "throughput_sd": float(np.std(per_sec)), "per_second": per_sec,
            "per_consumer_eps": sorted(per_cons.values()), "lag_at_end": lag_end,
            "saturated": lag_end > 0, "backlog": backlog, "prefill_s": prefill_s,
            "join_s": join_s}


def measure_sustainable(
    n: int, P: int, c: float, cost: list[str], bootstrap: str, fractions: list[float],  # noqa: N803
    level_s: int, eval_s: int, slo_ms: float, log_dir: Path,
) -> dict[str, Any]:
    """Stepped uniform input around the range-model capacity; pass/fail per level."""
    predicted = effective_capacity(P, n, c)
    rates = [f * predicted for f in fractions]
    topic, group = _new_topic(bootstrap, P)
    trace = log_dir / f"sustain_n{n}_trace.csv"
    trace.parent.mkdir(parents=True, exist_ok=True)
    per_sec_rates = [r for r in rates for _ in range(level_s)]
    pd.DataFrame({"t": range(len(per_sec_rates)), "rate": per_sec_rates}).to_csv(
        trace, index=False)
    col = Collector()
    sc = _scaler(bootstrap, topic, group, cost, col, log_dir / f"sustain_n{n}")
    lr = LagReader(bootstrap, topic, group, P)
    lags, p95s = [], []
    try:
        sc.spawn(n)
        _wait_joined(sc, col, min(n, P))
        time.sleep(3)
        t0 = math.ceil(time.time()) + 2
        prod = subprocess.Popen(
            [sys.executable, "-m", "testbed.producer", "--bootstrap", bootstrap, "--topic",
             topic, "--partitions", str(P), "--trace", str(trace), "--t0", str(t0),
             "--port", str(col.port)], cwd=REPO_ROOT)
        for s in range(len(per_sec_rates)):
            while time.time() < t0 + s + 1.6:
                time.sleep(0.05)
            lags.append(lr.lag())
            h, _ = col.second(t0 + s)
            p95s.append(hist_quantile(h, 0.95))
        prod.wait(timeout=60)
    finally:
        sc.shutdown()
        lr.close()
        col.close()
    levels = []
    for k, r in enumerate(rates):
        a, b = k * level_s + (level_s - eval_s), (k + 1) * level_s
        seg = np.asarray(lags[a:b], dtype=float)
        slope = float(np.polyfit(np.arange(len(seg)), seg, 1)[0])
        p95 = float(np.nanmedian(p95s[a:b]))
        levels.append({"fraction": fractions[k], "rate_eps": r, "lag_slope_eps": slope,
                       "lag_end": float(seg[-1]), "median_p95_ms": p95,
                       "sustainable": bool(slope < 0.02 * r and p95 <= slo_ms)})
    range_ok = all(lv["sustainable"] == (lv["fraction"] < 1.0) for lv in levels)
    naive = min(n, P) * c
    naive_ok = all(lv["sustainable"] == (lv["rate_eps"] < naive) for lv in levels)
    return {"n": n, "predicted_range_eps": predicted, "predicted_naive_eps": naive,
            "levels": levels, "matches_range_model": range_ok,
            "matches_naive_model": naive_ok, "lag_series": lags, "p95_series": p95s}


def measure_delays(
    P: int, c: float, cost: list[str], bootstrap: str, dcfg: dict[str, Any],  # noqa: N803
    log_dir: Path,
) -> dict[str, Any]:
    """Startup and rebalance delays over a sequence of scale actions under steady load."""
    topic, group = _new_topic(bootstrap, P)
    targets = dcfg["targets"]
    gap, warm = dcfg["gap_s"], dcfg["warm_s"]
    rate = dcfg["rate_frac"] * effective_capacity(P, min(targets + [dcfg["n0"]]), c)
    duration = int(warm + gap * (len(targets) + 1))
    trace = log_dir / "delay_trace.csv"
    trace.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"t": range(duration), "rate": [rate] * duration}).to_csv(trace, index=False)
    col = Collector()
    sc = _scaler(bootstrap, topic, group, cost, col, log_dir / "delays")
    try:
        sc.spawn(dcfg["n0"])
        _wait_joined(sc, col, dcfg["n0"])
        time.sleep(3)
        t0 = math.ceil(time.time()) + 2
        prod = subprocess.Popen(
            [sys.executable, "-m", "testbed.producer", "--bootstrap", bootstrap, "--topic",
             topic, "--partitions", str(P), "--trace", str(trace), "--t0", str(t0),
             "--port", str(col.port)], cwd=REPO_ROOT)
        for i, target in enumerate(targets):
            when = t0 + warm + i * gap
            while time.time() < when:
                time.sleep(0.05)
            sc.update_from_events(col.events_snapshot())
            sc.apply(target, when - t0)
        prod.wait(timeout=duration + 60)
        time.sleep(2)
    finally:
        sc.shutdown()
        col.close()
    events = col.events_snapshot()
    starts = [s for s in startup_delays(sc, events) if s["spawned"] > t0]
    episodes = [e for e in rebalance_episodes(events) if e["start"] > t0]
    quiet = []
    for s in range(t0 + int(warm), t0 + duration):
        if any(e["start"] - 3 <= s + 1 and s <= e["end"] + 3 for e in episodes):
            continue
        h, n = col.second(s)
        if n > 0:
            quiet.append(hist_quantile(h, 0.5))
    return {"rate_eps": rate, "startup": starts, "episodes": episodes, "actions": sc.actions,
            "t0": t0, "quiet_p50_ms": quiet}


def _fit_through_origin(x: np.ndarray, y: np.ndarray) -> tuple[float, float]:
    c = float((x @ y) / (x @ x))
    ss_res = float(((y - c * x) ** 2).sum())
    ss_tot = float(((y - y.mean()) ** 2).sum())
    return c, 1 - ss_res / ss_tot if ss_tot > 0 else math.nan


def _stats(xs: list[float | None]) -> dict[str, float]:
    a = np.asarray([x for x in xs if x is not None], dtype=float)
    if not len(a):
        return {"n": 0}
    return {"n": int(len(a)), "mean": float(a.mean()), "p50": float(np.median(a)),
            "p95": float(np.percentile(a, 95)), "min": float(a.min()), "max": float(a.max())}


def plot_capacity(sat: list[dict[str, Any]], sus: list[dict[str, Any]], P: int,  # noqa: N803
                  c: float, path: Path, source: str) -> None:
    """Measured capacity vs N: saturation throughput and sustainable-rate brackets."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    ns = np.arange(1, P + 1)
    fig, ax = plt.subplots(figsize=(8.5, 4.5), dpi=130)
    ax.plot(ns, c * ns, color="#f47230", lw=2, ls="--", label="naive model c·N")
    ax.step(ns, [effective_capacity(P, n, c) for n in ns], where="mid", color="#257de0",
            lw=2, label="range-assignment model c·P/⌈P/N⌉")
    ax.errorbar([r["n"] for r in sat], [r["throughput_eps"] for r in sat],
                yerr=[r["throughput_sd"] for r in sat], fmt="s", ms=7, color="#1f1f1f",
                capsize=3, label="saturation throughput (backlog in every partition)")
    first = True
    for r in sus:
        for lv in r["levels"]:
            ok = lv["sustainable"]
            ax.plot(r["n"] + 0.15, lv["rate_eps"], "o" if ok else "x", ms=7,
                    color="#00b894" if ok else "#ec4647",
                    label=None if not first else "uniform input: ○ sustained / × lag grew")
            first = False
    ax.set_xlabel("consumers N")
    ax.set_ylabel("events/s")
    ax.set_xticks(ns)
    ax.grid(axis="y", color="#e6e6e6")
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    ax.legend(frameon=False, fontsize=7.5, loc="upper left")
    ax.set_title(f"[TESTBED, SYNTHETIC load] Measured capacity vs N (P = {P}, c = {c:.0f} eps)",
                 fontsize=10, loc="left")
    fig.text(0.01, 0.005, f"source: {source}", fontsize=7, color="#6b6b6b")
    fig.tight_layout(rect=(0, 0.02, 1, 1))
    fig.savefig(path)
    plt.close(fig)


def run_calibration(config_path: str | Path, out_root: str | Path = "results") -> Path:
    """Run the full calibration; write ``calibration/results.json`` and a results folder."""
    cfg = load_config(config_path)
    cal = cfg["calibration"]
    P = cfg["kafka"]["partitions"]  # noqa: N806
    bootstrap = cfg.get("testbed", {}).get("bootstrap", DEFAULT_BOOTSTRAP)
    cons = dict(cfg["consumer"])
    if cons.get("cost_mode", "sleep") == "cpu":
        cons["work_iterations"] = calibrate_work_iterations(cons["processing_cost_ms"], 9)
    cost = cost_args(cons)
    run_dir = Path(out_root) / make_run_id("calibration", 0)
    write_run_metadata(run_dir, cfg, seed=0, mode="calibration")
    logs = run_dir / "logs"
    _log(f"cost: {' '.join(cost)}")
    if cal.get("warmup_s", 0) > 0:
        _log(f"broker warm-up: {cal['warmup_s']} s of load (not measured)")
        measure_sustainable(cal.get("warmup_n", 4), P, cal["c_guess"], cost, bootstrap, [0.5],
                            int(cal["warmup_s"]), int(cal["warmup_s"]) // 2,
                            cfg["slo"]["p95_latency_ms"], logs / "warmup")

    sat = []
    for n in cal["saturation_n"]:
        r = measure_saturation(n, P, cost, bootstrap, cal["settle_s"], cal["measure_s"],
                               cal["c_guess"], logs)
        _log(f"saturation N={n}: {r['throughput_eps']:.0f} eps (sd {r['throughput_sd']:.0f}), "
             f"saturated={r['saturated']}")
        sat.append(r)
    x = np.array([min(r["n"], P) for r in sat], dtype=float)
    y = np.array([r["throughput_eps"] for r in sat])
    c, r2 = _fit_through_origin(x, y)
    _log(f"c = {c:.1f} eps per consumer (R^2 linear = {r2:.4f})")

    sus = []
    for n in cal["sustain_n"]:
        r = measure_sustainable(n, P, c, cost, bootstrap, cal["sustain_fractions"],
                                cal["level_s"], cal["eval_s"], cfg["slo"]["p95_latency_ms"],
                                logs)
        _log(f"sustain N={n}: " + ", ".join(
            f"{lv['rate_eps']:.0f}:{'ok' if lv['sustainable'] else 'LAG'}" for lv in r["levels"])
            + f" | range model {'matches' if r['matches_range_model'] else 'MISMATCH'}, "
            f"naive model {'matches' if r['matches_naive_model'] else 'mismatch'}")
        sus.append(r)

    dl = measure_delays(P, c, cost, bootstrap, cal["delays"], logs)
    ready = [s.get("ready_s") for s in dl["startup"]]
    join = [s.get("join_s") for s in dl["startup"]]
    durs = [e["duration"] for e in dl["episodes"]]
    quiet = dl["quiet_p50_ms"]
    base_lat = float(np.median(quiet)) - cons["processing_cost_ms"] if quiet else None
    _log(f"startup ready {_stats(ready).get('mean')}, rebalance {_stats(durs).get('mean')}, "
         f"base latency {base_lat}")

    results = {
        "loadavg_1m_at_end": os.getloadavg()[0] if hasattr(os, "getloadavg") else None,
        "bootstrap": bootstrap,
        "created_utc": dt.datetime.now(dt.UTC).isoformat(),
        "git_commit": git_commit(),
        "run_dir": str(Path(run_dir).as_posix()),
        "host": {"logical_cpus": os.cpu_count(), "platform": sys.platform},
        "partitions": P,
        "work": {"mode": cons.get("cost_mode", "sleep"), "cost_ms": cons["processing_cost_ms"],
                 "iterations_per_event": cons.get("work_iterations") or None},
        "capacity": {
            "c_eps": c, "r2_linear": r2,
            "method": "saturation throughput draining a backlog in every partition",
            "saturation": [{k: v for k, v in r.items() if k != "per_second"} for r in sat],
            "sustainable": [{k: v for k, v in r.items() if not k.endswith("_series")}
                            for r in sus],
            "range_model_matches_all": all(r["matches_range_model"] for r in sus),
            "naive_model_matches_all": all(r["matches_naive_model"] for r in sus),
        },
        "startup": {"ready_s_mean": _stats(ready).get("mean"), "ready_s": _stats(ready),
                    "join_s": _stats(join)},
        "rebalance": {"duration_s_mean": _stats(durs).get("mean"), "duration_s": _stats(durs)},
        "base_latency_ms": {"value": base_lat, "quiet_p50_ms": _stats(quiet),
                            "delay_test_rate_eps": dl["rate_eps"]},
    }
    (run_dir / "raw_saturation.json").write_text(json.dumps(sat, indent=1), encoding="utf-8")
    (run_dir / "raw_sustainable.json").write_text(json.dumps(sus, indent=1), encoding="utf-8")
    (run_dir / "raw_delays.json").write_text(json.dumps(dl, indent=1), encoding="utf-8")
    (run_dir / "results.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
    plot_capacity(sat, sus, P, c, run_dir / "capacity_vs_n.png", str(run_dir.as_posix()))
    out = REPO_ROOT / "calibration" / "results.json"
    out.write_text(json.dumps(results, indent=2), encoding="utf-8")
    _log(f"wrote {out} and {run_dir}")
    return run_dir
