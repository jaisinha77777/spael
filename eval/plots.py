"""Figures. Every title carries a SYNTHETIC label and every figure names its run folder.

Colours are fixed per policy (entity, never rank) using the reference categorical
palette order, so a policy has the same colour in every figure.
"""

from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

PALETTE = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2",
           "#ec4647"]
POLICY_ORDER = ["static_base", "static_peak", "reactive", "predictive_point", "proposed"]
# Ablation figures never show the baselines, so ablations reuse slots 6-8, then 1-2.
# `proposed` keeps slot 5 in both figure families.
ABLATION_SLOTS = {
    "abl_no_uncertainty": 5, "abl_no_lead_time": 6, "abl_no_cap": 7,
    "abl_no_hysteresis": 0, "abl_no_cost": 1,
}
INK, INK_2, GRID = "#1f1f1f", "#6b6b6b", "#e6e6e6"


def policy_color(name: str, order: list[str] | None = None) -> str:
    """Fixed colour per policy name (identity, never rank)."""
    if name in POLICY_ORDER:
        return PALETTE[POLICY_ORDER.index(name)]
    if name in ABLATION_SLOTS:
        return PALETTE[ABLATION_SLOTS[name]]
    extras = [n for n in (order or []) if n not in POLICY_ORDER and n not in ABLATION_SLOTS]
    i = extras.index(name) if name in extras else 0
    return PALETTE[(len(POLICY_ORDER) + i) % len(PALETTE)]


def _style(ax: plt.Axes) -> None:
    ax.grid(axis="y", color=GRID, lw=0.8)
    ax.set_axisbelow(True)
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    for s in ("left", "bottom"):
        ax.spines[s].set_color(INK_2)
    ax.tick_params(colors=INK_2, labelsize=8)
    ax.yaxis.label.set_color(INK)


def plot_policy_comparison(
    series: dict[str, pd.DataFrame],
    path: str | Path,
    title: str,
    slo_ms: float,
    partitions: int,
    source: str,
) -> Path:
    """Four stacked panels sharing the time axis: rate, N(t), lag, per-second p95."""
    fig, axes = plt.subplots(4, 1, figsize=(10, 9), dpi=130, sharex=True)
    names = list(series)
    first = next(iter(series.values()))
    ax = axes[0]
    ax.plot(first.t, first.input_rate, color=INK_2, lw=1.0)
    ax.set_ylabel("input rate\n(events/s)")
    for name in names:
        ts, col = series[name], policy_color(name, names)
        axes[1].step(ts.t, ts.active, where="post", color=col, lw=2, label=name)
        axes[2].plot(ts.t, ts.lag, color=col, lw=2)
        axes[3].plot(ts.t, ts.p95_ms, color=col, lw=2)
    axes[1].axhline(partitions, color=INK_2, lw=1, ls="--")
    axes[1].text(first.t.iloc[0], partitions, f" P = {partitions}", va="bottom", fontsize=8,
                 color=INK_2)
    axes[1].set_ylabel("active\nconsumers N")
    axes[2].set_ylabel("consumer lag\n(events)")
    axes[3].axhline(slo_ms, color=INK_2, lw=1, ls="--")
    axes[3].text(first.t.iloc[0], slo_ms, f" SLO {slo_ms:.0f} ms", va="bottom", fontsize=8,
                 color=INK_2)
    axes[3].set_yscale("log")
    axes[3].set_ylabel("p95 latency (ms)\nper second, log")
    axes[3].set_xlabel("time (s)")
    for a in axes:
        _style(a)
    axes[1].legend(loc="center right", fontsize=8, frameon=False)
    fig.suptitle(f"[SYNTHETIC] {title}", color=INK, fontsize=11, x=0.01, ha="left")
    fig.text(0.01, 0.005, f"source: {source}", fontsize=7, color=INK_2)
    fig.tight_layout(rect=(0, 0.015, 1, 1))
    path = Path(path)
    fig.savefig(path)
    plt.close(fig)
    return path
