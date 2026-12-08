"""Mode B: run one policy on the real Kafka testbed, driven by a YAML config.

The predictor, policy and control loop are the same classes the simulator uses
(:func:`sim.runner.build_policy` and :class:`core.control.ControlLoop`). Per wall-clock
second the run:

1. waits until ``t0 + s + 1 + collect_delay_s``, so that consumers' histograms for second
   ``s`` have arrived,
2. builds the :class:`~core.interfaces.Observation` (input rate from the producer, lag
   from committed offsets, p95 from the merged histogram, joined consumers, utilisation),
3. calls ``ControlLoop.step`` and applies any target through the :class:`Scaler`.

The outputs match the simulator's (``timeseries.parquet``, ``events.json``,
``summary.json``), plus the measured startup and rebalance delays and consumer logs.
"""

from __future__ import annotations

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
import psutil

from calibration.calibrate import cost_args
from core.config import (
    REPO_ROOT,
    apply_calibration,
    load_config,
    make_run_id,
    write_run_metadata,
)
from core.control import ControlLoop
from core.interfaces import Observation
from eval.metrics import run_metrics
from eval.plots import plot_policy_comparison
from policies.static import StaticPolicy
from sim.engine import SimResult
from sim.runner import build_policy, consumers_for_rate, resolve_trace_params
from testbed.common import DEFAULT_BOOTSTRAP, bin_center_ms, hist_quantile
from testbed.exporter import Exporter
from testbed.infra import (
    Collector,
    LagReader,
    Scaler,
    create_topic,
    rebalance_episodes,
    startup_delays,
)
from workloads.generators import generate_trace


def _wait_until(t: float) -> None:
    while (d := t - time.time()) > 0:
        time.sleep(min(d, 0.05))


def _loadavg() -> float:
    """1-minute load average of the machine running the testbed (NaN where unsupported).

    Inside the Docker VM this flags runs disturbed by other load on the host.
    """
    try:
        return float(os.getloadavg()[0])
    except (AttributeError, OSError):
        return float("nan")


def run_policy(
    cfg: dict[str, Any], spec: dict[str, Any], rates: np.ndarray, tp: Any, run_dir: Path,
    seed: int,
) -> dict[str, Any]:
    """Run one policy on one trace on real Kafka; write outputs into ``run_dir``."""
    tb = cfg.get("testbed", {})
    bootstrap = tb.get("bootstrap", DEFAULT_BOOTSTRAP)
    P = cfg["kafka"]["partitions"]  # noqa: N806
    c = cfg["consumer"]["capacity_eps"]
    slo = cfg["slo"]["p95_latency_ms"]
    collect_delay = tb.get("collect_delay_s", 0.6)
    warm_timeout = tb.get("join_timeout_s", 60)

    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "logs").mkdir(exist_ok=True)
    pd.DataFrame({"t": np.arange(len(rates)), "rate": rates}).to_csv(
        run_dir / "trace.csv", index=False)
    tag = uuid.uuid4().hex[:8]
    topic, group = f"aas-{tag}", f"aas-{tag}-g"
    create_topic(bootstrap, topic, P)

    policy, predictor, horizon = build_policy(spec, cfg, tp)
    n0 = policy.n if isinstance(policy, StaticPolicy) else consumers_for_rate(
        tp.base_rate, P, c)
    loop = ControlLoop(policy, predictor, cfg["controller"]["decision_interval_s"], horizon)
    exporter = Exporter(tb.get("metrics_port", 8000), run_dir.parent.name, spec["name"], P, slo)

    col = Collector()
    scaler = Scaler(["--bootstrap", bootstrap, "--topic", topic, "--group", group,
                     *cost_args(cfg["consumer"]), "--port", str(col.port)],
                    run_dir / "logs")
    lag_reader = LagReader(bootstrap, topic, group, P)
    procs: dict[int, psutil.Process] = {}
    rows: list[dict[str, Any]] = []
    lat_v, lat_w, lat_s = [], [], []
    try:
        scaler.spawn(n0)
        scaler.target = n0
        t_join = time.time()
        while time.time() - t_join < warm_timeout:
            scaler.update_from_events(col.events_snapshot())
            if scaler.counts()[0] == n0:
                break
            time.sleep(0.1)
        else:
            raise RuntimeError(f"initial {n0} consumers did not join within {warm_timeout}s")
        time.sleep(tb.get("settle_s", 3.0))  # let the initial join rebalances finish
        t0 = math.ceil(time.time()) + 2
        prod = subprocess.Popen(
            [sys.executable, "-m", "testbed.producer", "--bootstrap", bootstrap, "--topic",
             topic, "--partitions", str(P), "--trace", str(run_dir / "trace.csv"),
             "--t0", str(t0), "--port", str(col.port)],
            cwd=REPO_ROOT, stdout=(run_dir / "logs" / "producer.log").open("wb"),
            stderr=subprocess.STDOUT,
        )
        T = len(rates)  # noqa: N806
        drain_max = cfg.get("sim", {}).get("drain_max_s", 120)
        s = 0
        while True:
            _wait_until(t0 + s + 1 + collect_delay)
            hist, n_done = col.second(t0 + s)
            lag = lag_reader.lag()
            scaler.update_from_events(col.events_snapshot())
            joined, starting = scaler.counts()
            produced = col.produced.get(s, 0)
            p95 = hist_quantile(hist, 0.95)
            lagging = lag > 0
            violation = (n_done > 0 and p95 > slo) or (n_done == 0 and lagging)
            obs = Observation(
                t=float(s + 1), input_rate=float(produced), lag=int(lag),
                p95_latency_ms=float(p95 if n_done > 0 else (1e9 if lagging else 0.0)),
                active_consumers=joined,
                cpu_util=n_done / (joined * c) if joined else 0.0,
            )
            target = loop.step(obs)
            if target is not None:
                scaler.apply(target, float(s + 1))
            cpu = mem = 0.0
            for h in scaler.handles:
                if h.proc.poll() is None:
                    pr = procs.get(h.cid)
                    if pr is None:
                        try:
                            pr = procs[h.cid] = psutil.Process(h.proc.pid)
                            pr.cpu_percent(None)
                        except psutil.Error:
                            continue
                    try:
                        cpu += pr.cpu_percent(None)
                        mem += pr.memory_info().rss / 2**20
                    except psutil.Error:
                        pass
            fc = loop.last_forecast
            nz = np.nonzero(hist)[0]
            lat_v.append(bin_center_ms(nz))
            lat_w.append(hist[nz])
            lat_s.append(np.full(len(nz), s))
            rows.append({
                "t": s, "input_rate": float(produced), "processed": n_done, "lag": float(lag),
                "n_completed": n_done, "p50_ms": hist_quantile(hist, 0.5), "p95_ms": p95,
                "p99_ms": hist_quantile(hist, 0.99), "active": joined, "starting": starting,
                "target": scaler.target, "stall_s": 0.0,
                "consumer_s": float(len(scaler.live())), "slo_violation": bool(violation),
                "fc_point": fc.point if fc else math.nan,
                "fc_lower": fc.lower if fc else math.nan,
                "fc_upper": fc.upper if fc else math.nan,
                "cpu_pct": cpu, "mem_mb": mem, "loadavg_1m": _loadavg(),
            })
            exporter.publish(rows[-1])
            s += 1
            if s >= T and (lag == 0 or s >= T + drain_max):
                break
        prod.wait(timeout=60)
    finally:
        scaler.shutdown()
        time.sleep(1.0)
        lag_reader.close()
        col.close()

    events = col.events_snapshot()
    episodes = rebalance_episodes(events)
    ts = pd.DataFrame(rows)
    for ep in episodes:  # stall seconds per row from measured rebalance episodes
        a, b = ep["start"] - t0, ep["end"] - t0
        for i in range(max(0, int(a)), min(len(ts), int(b) + 1)):
            ts.loc[i, "stall_s"] += max(0.0, min(i + 1, b) - max(i, a))
    starts = startup_delays(scaler, events)
    res = SimResult(
        timeseries=ts,
        latencies_ms=np.concatenate(lat_v) if lat_v else np.array([]),
        latency_weights=np.concatenate(lat_w) if lat_w else np.array([]),
        latency_second=np.concatenate(lat_s) if lat_s else np.array([]),
        events=[*scaler.actions, *getattr(policy, "events", [])],
        trace_end_s=T,
    )
    m = run_metrics(res, warmup_s=cfg["run"]["warmup_s"], partitions=P,
                    recovery_lag_threshold=c * slo / 1000.0,
                    horizon_s=horizon if predictor is not None else None,
                    cap_hits=getattr(policy, "cap_hits", 0))
    runtime_starts = [d for d in starts if d["spawned"] > t0]
    m.update({
        "measured_ready_s_mean": _mean([d.get("ready_s") for d in runtime_starts]),
        "measured_join_s_mean": _mean([d.get("join_s") for d in runtime_starts]),
        "measured_rebalance_s_mean": _mean([e["duration"] for e in episodes if e["start"] > t0]),
        "measured_rebalance_count": sum(e["start"] > t0 for e in episodes),
        "cpu_pct_mean": float(ts["cpu_pct"].mean()), "mem_mb_max": float(ts["mem_mb"].max()),
    })
    ts.to_parquet(run_dir / "timeseries.parquet", index=False)
    raw = {"t0": t0, "topic": topic, "consumer_events": events, "rebalance_episodes": episodes,
           "startup": starts, "actions": res.events}
    (run_dir / "events.json").write_text(json.dumps(raw, indent=1), encoding="utf-8")
    clean = {k: (None if isinstance(v, float) and math.isnan(v) else v) for k, v in m.items()}
    (run_dir / "summary.json").write_text(json.dumps(clean, indent=2), encoding="utf-8")
    return m


def _mean(xs: list[float | None]) -> float:
    v = [x for x in xs if x is not None]
    return float(np.mean(v)) if v else math.nan


def run_testbed(config_path: str | Path, out_root: str | Path = "results") -> Path:
    """Run every policy in the config on the testbed, one after another."""
    cfg = apply_calibration(load_config(config_path), require=True)
    tr = cfg["trace"]
    seed = int(tr.get("seed", cfg["run"]["seed"]))
    tp = resolve_trace_params(cfg, tr)
    rates = generate_trace(tr["type"], tp, seed)["rate"].to_numpy()
    run_dir = Path(out_root) / make_run_id(Path(config_path).stem, seed)
    write_run_metadata(run_dir, {**cfg, "resolved_trace_params": tp.__dict__}, seed,
                       mode="testbed")
    rows = []
    for spec in cfg["policies"]:
        print(f"[testbed] {spec['name']} ...", flush=True)
        m = run_policy(cfg, spec, rates, tp, run_dir / spec["name"], seed)
        rows.append({"policy": spec["name"], **m})
        print(f"[testbed] {spec['name']}: violation_s={m['slo_violation_s']} "
              f"consumer_s={m['consumer_seconds']:.0f}", flush=True)
    pd.DataFrame(rows).to_csv(run_dir / "summary.csv", index=False)
    series = {r["policy"]: pd.read_parquet(run_dir / r["policy"] / "timeseries.parquet")
              for r in rows}
    plot_policy_comparison(
        series, run_dir / "comparison.png",
        title=f"TESTBED (real Kafka) {Path(config_path).stem}: {tr['type']} trace, seed {seed}",
        slo_ms=cfg["slo"]["p95_latency_ms"], partitions=cfg["kafka"]["partitions"],
        source=str(run_dir.as_posix()),
    )
    return run_dir
