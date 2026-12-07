import json

import numpy as np
import pandas as pd
import pytest
import yaml

from core.config import REPO_ROOT
from eval.metrics import backlog_episodes, forecast_scores
from sim.runner import consumers_for_rate, run_experiment


def test_backlog_episodes():
    lag = np.array([0, 5, 20, 30, 0, 0, 50, 60])
    assert backlog_episodes(lag, 10) == [(2, 4), (6, 8)]
    assert backlog_episodes(np.zeros(5), 10) == []


def test_consumers_for_rate_respects_range_assignment():
    # P=12, c=1000: N=7..11 give the same capacity as N=6 (6000), so 6500 needs 12.
    assert consumers_for_rate(1200, 12, 1000) == 2
    assert consumers_for_rate(5000, 12, 1000) == 6
    assert consumers_for_rate(6500, 12, 1000) == 12
    assert consumers_for_rate(99999, 12, 1000) == 12


def test_forecast_scores_on_decision_rows():
    ts = pd.DataFrame({
        "input_rate": [10.0] * 10 + [20.0] * 10,
        "fc_point": [10.0] * 5 + [20.0] * 15,
        "fc_lower": [9.0] * 5 + [15.0] * 15,
        "fc_upper": [11.0] * 5 + [25.0] * 15,
    })
    s = forecast_scores(ts, horizon_s=5)
    # Scored rows: 0 (target rate[5] = 10, point 10) and 5 (target rate[10] = 20, point 20).
    assert s["forecast_mae"] == 0.0 and s["forecast_coverage"] == 1.0


def test_run_experiment_end_to_end(tmp_path):
    cfg = {
        "extends": str((REPO_ROOT / "configs" / "base.yaml").as_posix()),
        # Pin the placeholder system model so this test does not depend on calibration.
        "consumer": {"calibration_file": "calibration/_does_not_exist.json"},
        "trace": {"type": "burst", "seed": 3,
                  "overrides": {"duration_s": 200, "onset_s": 100, "hold_s": 30,
                                "precursor_s": 0}},
        "policies": [{"name": "static_base", "kind": "static", "n": "base"},
                     {"name": "static_peak", "kind": "static", "n": "peak"}],
    }
    path = tmp_path / "tiny.yaml"
    path.write_text(yaml.safe_dump(cfg))
    run_dir = run_experiment(path, out_root=tmp_path / "results")
    for f in ("config.yaml", "meta.json", "summary.csv", "comparison.png",
              "static_base/timeseries.parquet", "static_peak/summary.json"):
        assert (run_dir / f).exists(), f
    summ = pd.read_csv(run_dir / "summary.csv").set_index("policy")
    assert summ.loc["static_peak", "slo_violation_s"] == 0
    assert summ.loc["static_base", "slo_violation_s"] > 0
    assert summ.loc["static_base", "consumer_seconds"] < summ.loc["static_peak", "consumer_seconds"]
    assert bool(summ["n_le_p_always"].all())
    peak = json.loads((run_dir / "static_peak" / "summary.json").read_text())
    assert peak["latency_p95_ms"] == pytest.approx(6.0, abs=1.0)
