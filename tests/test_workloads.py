import numpy as np
import pytest

from core.config import REPO_ROOT, load_config
from workloads.generators import (
    TRACE_TYPES,
    TraceParams,
    burst_onsets,
    generate_trace,
    load_trace,
    multi_burst_onsets,
    params_from_config,
    save_trace,
)

CFG = load_config(REPO_ROOT / "configs" / "traces.yaml")


@pytest.mark.parametrize("kind", TRACE_TYPES)
def test_deterministic_per_seed(kind):
    p = params_from_config(CFG, kind)
    a = generate_trace(kind, p, seed=1)
    b = generate_trace(kind, p, seed=1)
    c = generate_trace(kind, p, seed=2)
    assert a.equals(b)
    assert not np.allclose(a["rate"], c["rate"])
    assert len(a) == p.duration_s
    assert (a["rate"] >= 0).all()
    assert a["t"].tolist() == list(range(p.duration_s))


def test_unknown_param_rejected():
    with pytest.raises(ValueError, match="Unknown trace parameter"):
        params_from_config(CFG, "burst", {"onsett_s": 1})


def test_burst_step_and_precursor_shapes():
    base = TraceParams(noise=0.0, onset_s=600, hold_s=100, base_rate=1000, peak_rate=9000)
    step = generate_trace("burst", base, 0)["rate"].to_numpy()
    assert np.all(step[:600] == 1000)  # nothing before a pure step
    assert np.all(step[600:700] == 9000)
    assert np.all(step[700:] == 1000)

    pre = TraceParams(**{**base.__dict__, "precursor_s": 60, "precursor_frac": 0.2})
    r = generate_trace("burst", pre, 0)["rate"].to_numpy()
    assert np.all(r[:540] == 1000)
    assert np.all(np.diff(r[540:600]) > 0)  # strictly rising precursor
    assert r[599] <= 1000 + 0.2 * 8000 + 1e-9
    assert r[600] == 9000


def test_ramp_and_periodic_bounds():
    p = TraceParams(noise=0.0, base_rate=100, peak_rate=500, ramp_start_s=10, ramp_s=50)
    r = generate_trace("ramp", p, 0)["rate"].to_numpy()
    assert r[9] == 100 and r[59] == pytest.approx(500) and r[-1] == 500
    per = generate_trace("periodic", p, 0)["rate"].to_numpy()
    assert per.min() >= 100 - 1e-9 and per.max() <= 500 + 1e-9


def test_multi_burst_onsets_seeded_and_non_overlapping():
    p = params_from_config(CFG, "multi_burst")
    on1 = multi_burst_onsets(p, np.random.default_rng(5))
    on2 = multi_burst_onsets(p, np.random.default_rng(5))
    assert on1 == on2 and len(on1) >= 1
    span = p.rise_s + p.hold_s + p.precursor_s
    assert all(b - a >= span for a, b in zip(on1, on1[1:], strict=False))
    assert all(o + p.rise_s + p.hold_s <= p.duration_s for o in on1)


def test_burst_onsets_match_trace():
    p = params_from_config(CFG, "multi_burst", {"noise": 0.0})
    df = generate_trace("multi_burst", p, 9)
    ons = burst_onsets("multi_burst", p, 9)
    assert [o for o, _ in ons] == multi_burst_onsets(p, np.random.default_rng(9))
    for o, _ in ons:
        assert df["rate"][o] == p.peak_rate and df["rate"][o - p.precursor_s - 1] == p.base_rate
    assert burst_onsets("periodic", p, 0) == []
    assert burst_onsets("burst", TraceParams(onset_s=7, rise_s=3), 0) == [(7, 3)]


def test_rise_time_shape():
    p = TraceParams(noise=0.0, onset_s=100, rise_s=10, hold_s=50, base_rate=0, peak_rate=1000)
    r = generate_trace("burst", p, 0)["rate"].to_numpy()
    assert r[99] == 0 and r[100] == pytest.approx(100) and r[109] == pytest.approx(1000)
    assert np.all(r[110:160] == 1000) and r[160] == 0


def test_save_load_roundtrip(tmp_path):
    p = params_from_config(CFG, "burst")
    df = generate_trace("burst", p, 3)
    path = save_trace(df, "burst", p, 3, tmp_path)
    assert path.name == "burst_pre60_s3.csv"
    back = load_trace(path)
    assert np.allclose(back["rate"], df["rate"], atol=1e-3)
    assert '"synthetic": true' in path.with_suffix(".json").read_text()
