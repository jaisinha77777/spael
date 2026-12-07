import numpy as np
import pytest

from core.interfaces import Predictor
from predictors import ConformalPredictor, make_predictor
from predictors.evaluate import evaluate_on_trace, obs_from_rate


def feed(pred, series):
    for t, x in enumerate(series):
        pred.update(obs_from_rate(float(t), float(x)))
    return pred


@pytest.mark.parametrize("name", ["last_value", "ewma", "holt", "linear_ar"])
def test_constant_series_forecast_is_constant(name):
    p = feed(make_predictor(name), np.full(200, 500.0))
    assert isinstance(p, Predictor)
    f = p.forecast(10)
    assert f.point == pytest.approx(500.0, rel=1e-6)
    assert f.lower == f.point == f.upper and f.coverage is None


@pytest.mark.parametrize("name", ["holt", "linear_ar"])
def test_trend_predictors_extrapolate_ramp(name):
    ramp = 100.0 + 5.0 * np.arange(300)
    p = feed(make_predictor(name), ramp)
    # truth at t = 299 + 13 is 100 + 5*312 = 1660; last value would be 1595.
    assert p.forecast(13).point == pytest.approx(1660, abs=5)


def test_linear_ar_learns_sinusoid_better_than_last_value():
    t = np.arange(600)
    x = 1000 + 400 * np.sin(2 * np.pi * t / 60)
    m_ar = evaluate_on_trace(x, "linear_ar", {}, horizon_s=10, coverage=0.9, warmup_s=320)
    m_lv = evaluate_on_trace(x, "last_value", {}, horizon_s=10, coverage=0.9, warmup_s=320)
    assert m_ar["mae"] < 0.1 * m_lv["mae"]


def test_onset_metrics_step_is_missed_and_flat_is_nan():
    x = np.full(400, 1000.0)
    x[300:] = 5000.0
    m = evaluate_on_trace(x, "last_value", {}, 10, 0.9, warmup_s=0, onsets=[(300, 0)])
    # Every forecast targeting [300, 310) was issued before the step: point predicted 1000.
    assert m["onset_point_shortfall_pct"] == pytest.approx(80.0)
    assert m["onset_coverage"] == 0.0
    flat = evaluate_on_trace(np.full(200, 5.0), "ewma", {}, 5, 0.9, warmup_s=0)
    assert np.isnan(flat["onset_coverage"])


def test_forecast_before_update_raises():
    with pytest.raises(RuntimeError):
        make_predictor("ewma").forecast(5)


def test_horizon_steps_follow_tick_length():
    p = make_predictor("holt", {"alpha": 1.0, "beta": 1.0})
    for i in range(20):  # 5-second ticks, rate rising 10 per tick
        p.update(obs_from_rate(5.0 * i, 10.0 * i))
    assert p.forecast(15).point == pytest.approx(190 + 30, abs=1e-6)  # 3 ticks ahead


@pytest.mark.parametrize("base", ["ewma", "last_value"])
def test_conformal_coverage_on_stationary_series(base):
    """Acceptance criterion: coverage within ±3% of target on a stationary series."""
    target = 0.9
    covs = []
    for seed in range(5):
        rng = np.random.default_rng(seed)
        x = 1000 + 100 * rng.standard_normal(3000)
        m = evaluate_on_trace(x, base, {}, horizon_s=5, coverage=target, warmup_s=0)
        covs.append(m["coverage"])
    assert abs(np.mean(covs) - target) <= 0.03, covs


def test_conformal_interval_valid_and_uncalibrated_at_start():
    rng = np.random.default_rng(0)
    p = ConformalPredictor(make_predictor("ewma"), horizon_s=5, coverage=0.8, min_residuals=30)
    feed(p, 1000 + 50 * rng.standard_normal(10))
    assert p.forecast(5).coverage is None
    feed(p, 1000 + 50 * rng.standard_normal(200))
    f = p.forecast(5)
    assert f.coverage == 0.8
    assert 0 <= f.lower < f.point < f.upper
    assert p.empirical_coverage is not None


def test_conformal_lower_clipped_at_zero():
    rng = np.random.default_rng(1)
    p = ConformalPredictor(make_predictor("last_value"), horizon_s=3, coverage=0.9)
    feed(p, np.abs(5 * rng.standard_normal(300)))
    assert p.forecast(3).lower >= 0.0


def test_aci_adjusts_toward_target_under_shift():
    """With a variance jump, ACI coverage after the shift is closer to target than plain."""
    rng = np.random.default_rng(3)
    calm = 1000 + 10 * rng.standard_normal(1000)
    x = np.concatenate([calm, 1000 + 80 * rng.standard_normal(600)])
    covs = {}
    for eta in (0.0, 0.02):
        p = ConformalPredictor(make_predictor("ewma"), 5, 0.9, window=300, aci_eta=eta)
        feed(p, x[:1000])
        before = (p.n_covered, p.n_evaluated)
        for t in range(1000, len(x)):
            p.update(obs_from_rate(float(t), float(x[t])))
        covs[eta] = (p.n_covered - before[0]) / (p.n_evaluated - before[1])
    assert abs(covs[0.02] - 0.9) < abs(covs[0.0] - 0.9)
