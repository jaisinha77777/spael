"""Capacity and delay calibration on the real Kafka testbed (Mode B).

Steps (all values are measured; nothing is assumed):

1. **Work loop.** Iterations of ``burn()`` that take ``processing_cost_ms`` on the idle host.
2. **Capacity per N.** For each N in ``n_values``, a fresh topic is pre-filled with a
   backlog larger than N consumers can drain in the window. N consumers join, and after
   ``settle_s`` the completed events/s are averaged over ``measure_s``. Draining a
   backlog measures *saturation* throughput, which is the quantity the fluid simulator
   uses as group capacity. If the backlog empties early the measurement is flagged.
3. **Model fit.** ``c`` is fitted by least squares through the origin under two models:
   range-assignment ``throughput = c · P / ceil(P/N)`` and naive ``throughput = c · N``.
   R² for both is reported, so the useful-sizes effect is tested, not assumed.
4. **Delays.** Under steady load, a sequence of scale actions is applied. Measured:
   spawn→ready (process start + client init = the simulator's startup delay),
   spawn→first assignment, and each rebalance stall (first revoke → all re-assigned).
5. **Base latency.** Median per-second p50 latency outside rebalances, minus the
   processing cost.

Results go to ``calibration/results.json`` (read by :func:`core.config.apply_calibration`)
and to ``results/<run_id>/`` together with raw data and a capacity figure.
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


def _wait_joined(scaler: Scaler, col: Collector, n: int, timeout: float = 90) -> float:
    t = time.time()
    while time.time() - t < timeout:
        scaler.update_from_events(col.events_snapshot())
        if scaler.counts()[0] >= n:
            return time.time() - t
        time.sleep(0.1)
    raise RuntimeError(f"{n} consumers did not join within {timeout}s")


def measure_capacity(
    n: int, P: int, iters: int, bootstrap: str, settle_s: float, measure_s: float,  # noqa: N803
    c_guess: float, log_dir: Path,
) -> dict[str, Any]:
    """Saturation throughput of N consumers draining a pre-filled backlog."""
    tag = uuid.uuid4().hex[:8]
    topic, group = f"aas-cal-{tag}", f"aas-cal-{tag}-g"
    create_topic(bootstrap, topic, P)
    units = P / math.ceil(P / min(n, P))
    backlog = int(units * c_guess * 2.0 * (settle_s + measure_s + 30))
    t = time.time()
    subprocess.run([sys.executable, "-m", "testbed.producer", "--bootstrap", bootstrap,
                    "--topic", topic, "--partitions", str(P), "--prefill", str(backlog)],
                   check=True, cwd=REPO_ROOT)
    prefill_s = time.time() - t
    col = Collector()
    d = log_dir / f"cap_n{n}"
    d.mkdir(parents=True, exist_ok=True)
    sc = Scaler(["--bootstrap", bootstrap, "--topic", topic, "--group", group,
                 "--iters", str(iters), "--port", str(col.port)], d)
    lr = LagReader(bootstrap, topic, group, P)
    try:
        sc.spawn(n)
        join_s = _wait_joined(sc, col, min(n, P) if n <= P else P)
        time.sleep(settle_s)
        s0 = int(time.time()) + 1
        time.sleep(measure_s + 1.5)
        secs = list(range(s0, s0 + int(measure_s)))
        per_sec = [col.second(s)[1] for s in secs]
        with col.lock:
            per_cons = {}
            for (cid, s), v in col.per_consumer.items():
                if s in secs:
                    per_cons[cid] = per_cons.get(cid, 0) + v / len(secs)
        lag_end = lr.lag()
    finally:
        sc.shutdown()
        lr.close()
        col.close()
    eps = rebalance_episodes(col.events_snapshot())
    return {
        "n": n, "throughput_eps": float(np.mean(per_sec)), "throughput_sd": float(np.std(per_sec)),
        "per_second": per_sec, "per_consumer_eps": sorted(per_cons.values()),
        "lag_at_end": lag_end, "saturated": lag_end > 0, "backlog": backlog,
        "prefill_s": prefill_s, "join_s": join_s,
        "rebalances_in_window": sum(s0 <= e["start"] < s0 + measure_s for e in eps),
        "model_units": units,
    }


def measure_delays(
    P: int, iters: int, bootstrap: str, dcfg: dict[str, Any], log_dir: Path,  # noqa: N803
    processing_ms: float,
) -> dict[str, Any]:
    """Startup and rebalance delays over a sequence of scale actions under steady load."""
    tag = uuid.uuid4().hex[:8]
    topic, group = f"aas-cal-{tag}", f"aas-cal-{tag}-g"
    create_topic(bootstrap, topic, P)
    targets = dcfg["targets"]
    gap, warm = dcfg["gap_s"], dcfg["warm_s"]
    duration = int(warm + gap * (len(targets) + 1))
    trace = log_dir / "delay_trace.csv"
    pd.DataFrame({"t": range(duration), "rate": [float(dcfg["rate_eps"])] * duration}).to_csv(
        trace, index=False)
    col = Collector()
    d = log_dir / "delays"
    d.mkdir(parents=True, exist_ok=True)
    sc = Scaler(["--bootstrap", bootstrap, "--topic", topic, "--group", group,
                 "--iters", str(iters), "--port", str(col.port)], d)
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
            _log(f"  delay test: action {i + 1}/{len(targets)} -> N={target}")
        prod.wait(timeout=duration + 60)
        time.sleep(2)
    finally:
        sc.shutdown()
        col.close()
    events = col.events_snapshot()
    starts = [s for s in startup_delays(sc, events) if s["spawned"] > t0]
    episodes = [e for e in rebalance_episodes(events) if e["start"] > t0]
    # Base latency: p50 in seconds at least 3 s away from any rebalance episode.
    quiet = []
    for s in range(t0 + int(warm), t0 + duration):
        if any(e["start"] - 3 <= s + 1 and s <= e["end"] + 3 for e in episodes):
            continue
        h, n = col.second(s)
        if n > 0:
            quiet.append(hist_quantile(h, 0.5))
    return {
        "startup": starts, "episodes": episodes, "actions": sc.actions, "t0": t0,
        "quiet_p50_ms": quiet, "processing_ms": processing_ms,
    }


def _fit_through_origin(x: np.ndarray, y: np.ndarray) -> tuple[float, float]:
    c = float((x @ y) / (x @ x))
    ss_res = float(((y - c * x) ** 2).sum())
    ss_tot = float(((y - y.mean()) ** 2).sum())
    return c, 1 - ss_res / ss_tot if ss_tot > 0 else math.nan


def _stats(xs: list[float]) -> dict[str, float]:
    a = np.asarray([x for x in xs if x is not None], dtype=float)
    if not len(a):
        return {"n": 0}
    return {"n": int(len(a)), "mean": float(a.mean()), "p50": float(np.median(a)),
            "p95": float(np.percentile(a, 95)), "min": float(a.min()), "max": float(a.max())}


def plot_capacity(rows: list[dict[str, Any]], P: int, c_fit: float, path: Path,  # noqa: N803
                  source: str) -> None:
    """Measured capacity vs N with the range-assignment and naive models."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    ink2 = "#6b6b6b"
    ns = np.arange(1, P + 1)
    fig, ax = plt.subplots(figsize=(8, 4.2), dpi=130)
    ax.plot(ns, c_fit * ns, color="#f47230", lw=2, ls="--",
            label="naive model c·N")
    ax.step(ns, [effective_capacity(P, n, c_fit) for n in ns], where="mid", color="#257de0",
            lw=2, label="range-assignment model c·P/⌈P/N⌉")
    x = [r["n"] for r in rows]
    y = [r["throughput_eps"] for r in rows]
    e = [r["throughput_sd"] for r in rows]
    ax.errorbar(x, y, yerr=e, fmt="o", ms=8, color="#1f1f1f", capsize=3,
                label="measured (mean ± sd per second)")
    ax.set_xlabel("consumers N")
    ax.set_ylabel("saturation throughput (events/s)")
    ax.set_xticks(ns)
    ax.grid(axis="y", color="#e6e6e6")
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    ax.legend(frameon=False, fontsize=8, loc="upper left")
    ax.set_title(f"[TESTBED, SYNTHETIC load] Measured group capacity vs N (P = {P}, "
                 f"fitted c = {c_fit:.0f} eps)", fontsize=10, loc="left")
    fig.text(0.01, 0.005, f"source: {source}", fontsize=7, color=ink2)
    fig.tight_layout(rect=(0, 0.02, 1, 1))
    fig.savefig(path)
    plt.close(fig)


def run_calibration(config_path: str | Path, out_root: str | Path = "results") -> Path:
    """Run the full calibration; write ``calibration/results.json`` and a results folder."""
    cfg = load_config(config_path)
    cal = cfg["calibration"]
    P = cfg["kafka"]["partitions"]  # noqa: N806
    bootstrap = cfg.get("testbed", {}).get("bootstrap", DEFAULT_BOOTSTRAP)
    cost_ms = cfg["consumer"]["processing_cost_ms"]
    run_dir = Path(out_root) / make_run_id("calibration", 0)
    write_run_metadata(run_dir, cfg, seed=0, mode="calibration")

    _log("calibrating the CPU work loop (idle host)")
    iters = calibrate_work_iterations(cost_ms, trials=9)
    _log(f"  {iters} iterations = {cost_ms} ms")

    cap_rows = []
    for n in cal["n_values"]:
        _log(f"capacity: N = {n}")
        r = measure_capacity(n, P, iters, bootstrap, cal["settle_s"], cal["measure_s"],
                             cal["c_guess"], run_dir / "logs")
        _log(f"  {r['throughput_eps']:.0f} eps (sd {r['throughput_sd']:.0f}), "
             f"saturated={r['saturated']}, rebalances in window={r['rebalances_in_window']}")
        cap_rows.append(r)

    x_eff = np.array([r["model_units"] for r in cap_rows])
    x_naive = np.array([min(r["n"], P) for r in cap_rows], dtype=float)
    y = np.array([r["throughput_eps"] for r in cap_rows])
    c_eff, r2_eff = _fit_through_origin(x_eff, y)
    c_naive, r2_naive = _fit_through_origin(x_naive, y)

    _log("delays: scale actions under steady load")
    dl = measure_delays(P, iters, bootstrap, cal["delays"], run_dir / "logs", cost_ms)
    ready = [s.get("ready_s") for s in dl["startup"]]
    join = [s.get("join_s") for s in dl["startup"]]
    durs = [e["duration"] for e in dl["episodes"]]
    base_lat = (float(np.median(dl["quiet_p50_ms"])) - cost_ms) if dl["quiet_p50_ms"] else None

    results = {
        "created_utc": dt.datetime.now(dt.UTC).isoformat(),
        "git_commit": git_commit(),
        "run_dir": str(Path(run_dir).as_posix()),
        "host": {"logical_cpus": os.cpu_count(), "platform": sys.platform},
        "partitions": P,
        "work": {"iterations_per_event": iters, "target_ms": cost_ms},
        "capacity": {
            "c_eps": c_eff, "r2_range_assignment_model": r2_eff,
            "c_eps_naive_model": c_naive, "r2_naive_model": r2_naive,
            "method": "saturation throughput draining a pre-filled backlog",
            "per_n": [{k: v for k, v in r.items() if k != "per_second"} for r in cap_rows],
        },
        "startup": {"ready_s_mean": _stats(ready).get("mean"), "ready_s": _stats(ready),
                    "join_s": _stats(join)},
        "rebalance": {"duration_s_mean": _stats(durs).get("mean"), "duration_s": _stats(durs)},
        "base_latency_ms": {"value": base_lat,
                            "quiet_p50_ms": _stats(dl["quiet_p50_ms"])},
    }
    (run_dir / "raw_capacity.json").write_text(json.dumps(cap_rows, indent=1), encoding="utf-8")
    (run_dir / "raw_delays.json").write_text(json.dumps(dl, indent=1), encoding="utf-8")
    (run_dir / "results.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
    plot_capacity(cap_rows, P, c_eff, run_dir / "capacity_vs_n.png", str(run_dir.as_posix()))
    out = REPO_ROOT / "calibration" / "results.json"
    out.write_text(json.dumps(results, indent=2), encoding="utf-8")
    _log(f"wrote {out} and {run_dir}")
    return run_dir
