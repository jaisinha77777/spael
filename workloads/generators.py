"""Seeded synthetic input-rate traces (events/sec at 1-second resolution).

All traces produced here are SYNTHETIC. Five shapes are supported:

- ``stable``: constant base rate with noise
- ``ramp``: linear ramp from base to peak, then hold
- ``burst``: step (or fast rise) to peak, hold, then drop back to base
- ``periodic``: sinusoid between base and peak
- ``multi_burst``: several bursts whose onsets follow a Poisson process

**Precursors.** ``burst`` and ``multi_burst`` accept ``precursor_s`` > 0. The rate then
climbs linearly from base to ``base + precursor_frac * (peak - base)`` over the
``precursor_s`` seconds before each onset. This gives a forecaster something to react to.
With ``precursor_s = 0`` the onset is a pure step, and **no forecaster can anticipate
it**: before the onset the series carries no information about when the step will come.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, fields
from pathlib import Path
from typing import Any, Literal

import numpy as np
import pandas as pd

TraceType = Literal["stable", "ramp", "burst", "periodic", "multi_burst"]
TRACE_TYPES: tuple[str, ...] = ("stable", "ramp", "burst", "periodic", "multi_burst")


@dataclass(frozen=True)
class TraceParams:
    """Parameters for every trace type. Fields not used by a type are ignored."""

    duration_s: int = 1200
    base_rate: float = 1200.0
    peak_rate: float = 10800.0
    noise: float = 0.05
    """Relative std of i.i.d. multiplicative Gaussian noise (0 = noiseless)."""

    # burst
    onset_s: int = 600
    hold_s: int = 180
    rise_s: int = 0
    """Seconds to rise from the pre-onset level to peak (0 = instantaneous step)."""
    precursor_s: int = 0
    precursor_frac: float = 0.15

    # ramp
    ramp_start_s: int = 300
    ramp_s: int = 300

    # periodic
    period_s: int = 600

    # multi_burst
    first_onset_min_s: int = 120
    mean_gap_s: float = 300.0
    """Mean of the exponential gap between the end of one burst and the next onset."""

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> TraceParams:
        """Build from a dict. Unknown keys raise, so config typos fail loudly."""
        known = {f.name for f in fields(cls)}
        unknown = set(d) - known
        if unknown:
            raise ValueError(f"Unknown trace parameter(s): {sorted(unknown)}")
        return cls(**d)


def params_from_config(
    cfg: dict[str, Any], kind: str, overrides: dict[str, Any] | None = None
) -> TraceParams:
    """Merge ``cfg['common']``, then ``cfg[kind]``, then ``overrides`` into TraceParams."""
    merged = {**cfg.get("common", {}), **(cfg.get(kind) or {}), **(overrides or {})}
    return TraceParams.from_dict(merged)


def _burst_profile(
    t: np.ndarray, onset: int, p: TraceParams, out: np.ndarray
) -> None:
    """Write one burst (precursor, rise, hold, drop) into ``out`` in place, taking the max."""
    pre_top = p.base_rate + p.precursor_frac * (p.peak_rate - p.base_rate)
    if p.precursor_s > 0:
        m = (t >= onset - p.precursor_s) & (t < onset)
        frac = (t[m] - (onset - p.precursor_s)) / p.precursor_s
        out[m] = np.maximum(out[m], p.base_rate + frac * (pre_top - p.base_rate))
    start_level = pre_top if p.precursor_s > 0 else p.base_rate
    if p.rise_s > 0:
        m = (t >= onset) & (t < onset + p.rise_s)
        frac = (t[m] - onset + 1) / p.rise_s
        out[m] = np.maximum(out[m], start_level + frac * (p.peak_rate - start_level))
    m = (t >= onset + p.rise_s) & (t < onset + p.rise_s + p.hold_s)
    out[m] = np.maximum(out[m], p.peak_rate)


def multi_burst_onsets(p: TraceParams, rng: np.random.Generator) -> list[int]:
    """Poisson burst onsets: exponential gaps, non-overlapping, each fitting before the end."""
    span = p.precursor_s + p.rise_s + p.hold_s
    onsets: list[int] = []
    t = p.first_onset_min_s + p.precursor_s + rng.exponential(p.mean_gap_s / 2)
    while t + p.rise_s + p.hold_s <= p.duration_s:
        onsets.append(int(t))
        t = t + p.rise_s + p.hold_s + p.precursor_s + rng.exponential(p.mean_gap_s)
    if not onsets and p.first_onset_min_s + span <= p.duration_s:
        onsets.append(p.first_onset_min_s + p.precursor_s)
    return onsets


def burst_onsets(kind: str, params: TraceParams, seed: int) -> list[tuple[int, int]]:
    """Return ``(onset_s, rise_s)`` for each load increase in the trace.

    ``burst`` and ``multi_burst`` give one entry per burst (``multi_burst`` uses the
    same RNG draws as :func:`generate_trace`). ``ramp`` gives its ramp as one entry
    with ``rise = ramp_s``. ``stable`` and ``periodic`` give no entries.
    """
    if kind == "burst":
        return [(params.onset_s, params.rise_s)]
    if kind == "multi_burst":
        return [(o, params.rise_s) for o in multi_burst_onsets(params, np.random.default_rng(seed))]
    if kind == "ramp":
        return [(params.ramp_start_s, params.ramp_s)]
    return []


def generate_trace(kind: str, params: TraceParams, seed: int) -> pd.DataFrame:
    """Generate a SYNTHETIC rate trace with columns ``t`` (int s) and ``rate`` (eps, ≥ 0).

    The same ``(kind, params, seed)`` always gives the same trace.
    """
    if kind not in TRACE_TYPES:
        raise ValueError(f"Unknown trace type {kind!r}; expected one of {TRACE_TYPES}")
    p = params
    rng = np.random.default_rng(seed)
    t = np.arange(p.duration_s, dtype=np.int64)
    rate = np.full(p.duration_s, p.base_rate, dtype=float)

    if kind == "ramp":
        m = (t >= p.ramp_start_s) & (t < p.ramp_start_s + p.ramp_s)
        rate[m] = p.base_rate + (t[m] - p.ramp_start_s + 1) / p.ramp_s * (
            p.peak_rate - p.base_rate
        )
        rate[t >= p.ramp_start_s + p.ramp_s] = p.peak_rate
    elif kind == "burst":
        _burst_profile(t, p.onset_s, p, rate)
    elif kind == "periodic":
        phase = 2 * np.pi * t / p.period_s
        rate = p.base_rate + (p.peak_rate - p.base_rate) * (0.5 - 0.5 * np.cos(phase))
    elif kind == "multi_burst":
        for onset in multi_burst_onsets(p, rng):
            _burst_profile(t, onset, p, rate)

    if p.noise > 0:
        rate = rate * (1.0 + p.noise * rng.standard_normal(p.duration_s))
    rate = np.clip(rate, 0.0, None)
    return pd.DataFrame({"t": t, "rate": rate})


def trace_stem(kind: str, seed: int, precursor_s: int) -> str:
    """File stem used for a saved trace, e.g. ``burst_pre60_s1``."""
    pre = f"_pre{precursor_s}" if kind in ("burst", "multi_burst") else ""
    return f"{kind}{pre}_s{seed}"


def save_trace(
    df: pd.DataFrame, kind: str, params: TraceParams, seed: int, out_dir: str | Path
) -> Path:
    """Save ``<stem>.csv`` and a ``<stem>.json`` sidecar (params, seed, SYNTHETIC flag)."""
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    stem = trace_stem(kind, seed, params.precursor_s)
    csv_path = out_dir / f"{stem}.csv"
    df.to_csv(csv_path, index=False, float_format="%.3f")
    meta = {"synthetic": True, "type": kind, "seed": seed, "params": asdict(params)}
    (out_dir / f"{stem}.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    return csv_path


def load_trace(path: str | Path) -> pd.DataFrame:
    """Load a trace CSV saved by :func:`save_trace`."""
    df = pd.read_csv(path)
    if list(df.columns) != ["t", "rate"]:
        raise ValueError(f"{path}: expected columns ['t', 'rate'], got {list(df.columns)}")
    return df


def plot_trace(df: pd.DataFrame, title: str, path: str | Path) -> Path:
    """Plot a trace to ``path`` (PNG). The title always carries a SYNTHETIC label."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(9, 3.2), dpi=120)
    ax.plot(df["t"], df["rate"], lw=0.9, color="#2a6fb0")
    ax.set_xlabel("time (s)")
    ax.set_ylabel("input rate (events/s)")
    ax.set_title(f"[SYNTHETIC] {title}")
    ax.set_ylim(bottom=0)
    ax.grid(alpha=0.3)
    fig.tight_layout()
    path = Path(path)
    fig.savefig(path)
    plt.close(fig)
    return path
