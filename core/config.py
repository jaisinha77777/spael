"""Config loading and run-metadata utilities.

Every experiment is driven by a YAML config plus a seed. ``write_run_metadata``
stores the resolved config, the seed, the git commit and the environment next to
the run's raw metrics, so every reported number traces back to its inputs.
"""

from __future__ import annotations

import copy
import datetime as dt
import json
import platform
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent


def load_config(path: str | Path, base: str | Path | None = None) -> dict[str, Any]:
    """Load a YAML config, optionally deep-merged on top of a base config.

    If the file has a top-level ``extends: <relative path>`` key, that file is
    loaded first and this one is merged over it. ``base`` (if given) is applied
    beneath everything.
    """
    path = Path(path)
    with path.open(encoding="utf-8") as fh:
        cfg: dict[str, Any] = yaml.safe_load(fh) or {}
    parent = cfg.pop("extends", None)
    if parent is not None:
        cfg = deep_merge(load_config(path.parent / parent), cfg)
    if base is not None:
        cfg = deep_merge(load_config(base), cfg)
    return cfg


def deep_merge(base: Mapping[str, Any], override: Mapping[str, Any]) -> dict[str, Any]:
    """Recursively merge ``override`` into ``base`` without mutating either."""
    out: dict[str, Any] = dict(base)
    for key, value in override.items():
        if isinstance(value, Mapping) and isinstance(out.get(key), Mapping):
            out[key] = deep_merge(out[key], value)
        else:
            out[key] = value
    return out


CALIBRATION_KEYS = {
    "capacity_eps": ("capacity", "c_eps"),
    "startup_delay_s": ("startup", "ready_s_mean"),
    "rebalance_delay_s": ("rebalance", "duration_s_mean"),
    "base_latency_ms": ("base_latency_ms", "value"),
    "work_iterations": ("work", "iterations_per_event"),
}


def apply_calibration(
    cfg: dict[str, Any], require: bool = False, path: str | Path | None = None
) -> dict[str, Any]:
    """Overlay measured values from ``calibration/results.json`` onto ``cfg['consumer']``.

    The placeholders in ``configs/base.yaml`` are used only if no calibration file exists,
    and then ``cfg['calibration']['applied']`` is False, so that is visible in
    ``config.yaml`` of every run. With ``require=True`` a missing file is an error.
    """
    path = Path(path or cfg.get("consumer", {}).get("calibration_file",
                                                    "calibration/results.json"))
    if not path.is_absolute():
        path = REPO_ROOT / path
    out = copy.deepcopy(dict(cfg))
    if not path.exists():
        if require:
            raise FileNotFoundError(f"{path} not found: run `aas calibrate` first")
        out["calibration"] = {"applied": False}
        return out
    cal = json.loads(path.read_text(encoding="utf-8"))
    for key, (section, field) in CALIBRATION_KEYS.items():
        value = cal.get(section, {}).get(field)
        if value is not None:
            out["consumer"][key] = value
    out["calibration"] = {"applied": True, "source": str(path.relative_to(REPO_ROOT)),
                          "git_commit": cal.get("git_commit"),
                          "created_utc": cal.get("created_utc")}
    return out


def git_commit(repo: Path = REPO_ROOT) -> str:
    """Return the current git commit hash, suffixed ``-dirty`` if the tree has changes.

    Returns ``"unknown"`` if git is unavailable or the directory is not a repo.
    """
    try:
        commit = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=repo, capture_output=True, text=True, check=True,
        ).stdout.strip()
        status = subprocess.run(
            ["git", "status", "--porcelain", "--untracked-files=no"],
            cwd=repo, capture_output=True, text=True, check=True,
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "unknown"
    return f"{commit}-dirty" if status else commit


def make_run_id(name: str, seed: int, now: dt.datetime | None = None) -> str:
    """Build a sortable run id like ``20261207T153000Z_sim_burst_s7``."""
    now = now or dt.datetime.now(dt.UTC)
    return f"{now.strftime('%Y%m%dT%H%M%SZ')}_{name}_s{seed}"


def write_run_metadata(
    run_dir: str | Path, config: Mapping[str, Any], seed: int, mode: str
) -> Path:
    """Write ``config.yaml`` and ``meta.json`` into ``run_dir`` and return the meta path."""
    run_dir = Path(run_dir)
    run_dir.mkdir(parents=True, exist_ok=True)
    with (run_dir / "config.yaml").open("w", encoding="utf-8") as fh:
        yaml.safe_dump(dict(config), fh, sort_keys=False)
    meta = {
        "seed": seed,
        "mode": mode,
        "git_commit": git_commit(),
        "created_utc": dt.datetime.now(dt.UTC).isoformat(),
        "python": sys.version.split()[0],
        "platform": platform.platform(),
    }
    meta_path = run_dir / "meta.json"
    meta_path.write_text(json.dumps(meta, indent=2), encoding="utf-8")
    return meta_path
