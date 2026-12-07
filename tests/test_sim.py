"""Simulator sanity tests (Phase 3 acceptance criteria) plus model details."""

import numpy as np
import pytest

from core.control import ControlLoop
from core.interfaces import Forecast, Observation
from policies.static import StaticPolicy
from sim.engine import (
    SimConfig,
    Simulator,
    effective_capacity,
    range_assignment,
    waterfill,
    weighted_quantile,
)


class Scripted:
    """Policy returning targets from a {decision_time: N} schedule (holds last value)."""

    def __init__(self, schedule: dict[float, int], n0: int) -> None:
        self.schedule, self.n = schedule, n0

    def decide(self, obs: Observation, forecast: Forecast | None) -> int:
        self.n = self.schedule.get(obs["t"], self.n)
        return self.n


def run(rate, seconds, n, partitions=12, c=1000.0, policy=None, **kw):
    cfg = SimConfig(partitions=partitions, capacity_eps=c, n_initial=n, drain_max_s=0, **kw)
    pol = policy or StaticPolicy(n, partitions=max(partitions, n))
    loop = ControlLoop(pol, None, decision_interval_s=1.0, horizon_s=0.0)
    rates = np.full(seconds, float(rate)) if np.isscalar(rate) else np.asarray(rate, float)
    return Simulator(cfg, rates, loop, seed=0).run()


def lag_slope(ts, t_from, t_to):
    seg = ts[(ts.t >= t_from) & (ts.t < t_to)]
    return np.polyfit(seg.t, seg.lag, 1)[0]


# ---- acceptance criteria ------------------------------------------------------------

def test_rate_below_capacity_lag_bounded():
    ts = run(3000, 600, n=4).timeseries  # capacity 4 * 1000 (12/4 = 3 partitions each)
    assert ts.lag.max() < 3000 * 0.2  # never more than ~0.2 s of input queued
    assert abs(lag_slope(ts, 100, 600)) < 1e-6
    assert not ts.slo_violation.iloc[5:].any()
    assert ts.p95_ms.iloc[5:].max() < 100


def test_rate_above_capacity_lag_grows_linearly():
    ts = run(3000, 300, n=2).timeseries  # capacity 2000 -> lag grows 1000/s
    assert lag_slope(ts, 10, 300) == pytest.approx(1000, rel=0.01)
    seg = ts[ts.t >= 10]
    resid = seg.lag - np.polyval(np.polyfit(seg.t, seg.lag, 1), seg.t)
    assert np.abs(resid).max() < 0.01 * seg.lag.max()  # linear, not curved
    assert ts.slo_violation.iloc[-50:].all()


def test_rate_above_partition_cap_grows_even_at_n_equals_p():
    ts = run(5000, 300, n=4, partitions=4).timeseries  # P*c = 4000
    assert lag_slope(ts, 10, 300) == pytest.approx(1000, rel=0.01)
    ts_more = run(5000, 300, n=8, partitions=4).timeseries  # extra consumers are idle
    assert lag_slope(ts_more, 10, 300) == pytest.approx(1000, rel=0.01)


def test_rebalance_pauses_consumption_for_configured_time():
    # Decision at t=100 to go 4 -> 5; startup 5 s -> join at 105; rebalance 3 s -> stall 105-108.
    pol = Scripted({100.0: 5}, n0=4)
    res = run(2000, 200, n=4, policy=pol, startup_delay_s=5.0, rebalance_delay_s=3.0)
    ts = res.timeseries
    assert (ts.processed[ts.t.isin([105, 106, 107])] == 0).all()
    assert ts.processed[ts.t == 104].item() > 0 and ts.processed[ts.t == 108].item() > 0
    assert ts.stall_s[ts.t.isin([105, 106, 107])].sum() == pytest.approx(3.0)
    assert ts.stall_s.sum() == pytest.approx(3.0)
    assert ts.lag[ts.t == 107].item() == pytest.approx(3 * 2000, rel=0.02)  # 3 s of input
    assert ts.slo_violation[ts.t.isin([105, 106, 107])].all()
    assert ts.active[ts.t == 104].item() == 4 and ts.active[ts.t == 105].item() == 5
    kinds = [e["kind"] for e in res.events]
    assert kinds == ["scale_up", "rebalance"]


# ---- model details ------------------------------------------------------------------

def test_range_assignment_and_effective_capacity():
    a = range_assignment(12, 5)
    assert [len(x) for x in a] == [3, 3, 2, 2, 2]
    assert sorted(p for x in a for p in x) == list(range(12))
    assert len(range_assignment(4, 9)) == 4
    assert effective_capacity(12, 5, 1000) == pytest.approx(4000)
    assert effective_capacity(12, 6, 1000) == pytest.approx(6000)


def test_uneven_assignment_limits_capacity():
    # N=5 on P=12: two consumers own 3 partitions, so at 4500 eps each gets 1125 > 1000.
    # Only those two fall behind: lag grows 2 * 125 = 250/s although N*c = 5000 > 4500.
    ts = run(4500, 300, n=5).timeseries
    assert lag_slope(ts, 20, 300) == pytest.approx(250, rel=0.03)
    assert ts.processed.iloc[20:].min() == pytest.approx(4250, rel=1e-6)  # no stalls over time
    assert run(3800, 300, n=5).timeseries.lag.max() < 3800  # below c*P/ceil(P/N) = 4000


def test_long_backlog_never_jams():
    """Regression: float residue on a nearly-served cohort used to block a partition."""
    ts = run(3000, 900, n=2, partitions=12).timeseries
    assert ts.processed.iloc[10:].min() == pytest.approx(2000, rel=1e-6)


def test_scale_down_removes_starting_first_and_rebalances_on_leave():
    pol = Scripted({10.0: 6, 11.0: 4, 30.0: 2}, n0=4)
    res = run(1000, 60, n=4, policy=pol, startup_delay_s=5.0, rebalance_delay_s=2.0)
    ts = res.timeseries
    assert ts.starting[ts.t == 10].item() == 2 and ts.starting[ts.t == 11].item() == 0
    assert ts.active[ts.t == 29].item() == 4 and ts.active[ts.t == 30].item() == 2
    assert [e["reason"] for e in res.events if e["kind"] == "rebalance"] == ["leave"]
    assert ts.stall_s.sum() == pytest.approx(2.0)


def test_resource_counts_starting_consumers():
    pol = Scripted({10.0: 3}, n0=1)
    ts = run(100, 40, n=1, policy=pol, startup_delay_s=5.0, rebalance_delay_s=1.0).timeseries
    assert ts.consumer_s[ts.t == 12].item() == pytest.approx(3.0)
    assert ts.active[ts.t == 12].item() == 1


def test_low_load_latency_is_processing_plus_base():
    ts = run(500, 120, n=12, base_latency_ms=5.0).timeseries
    assert ts.p95_ms.iloc[5:].max() < 5.0 + 1.0 + 5.0  # base + 1 ms service + small queueing


def test_backlog_latency_matches_queueing_delay():
    # 2 s of 4000 eps into capacity 2000: backlog 4000 events -> drains in 2 s at +2000 net.
    rates = np.r_[np.full(10, 1000.0), np.full(2, 4000.0), np.full(30, 1000.0)]
    ts = run(rates, None, n=2).timeseries
    assert ts.lag.max() == pytest.approx(4000, rel=0.05)
    assert ts.p95_ms.max() == pytest.approx(2000, rel=0.25)  # oldest wait ~ backlog / drain
    assert ts.lag.iloc[-1] < 1


def test_drain_tail_and_determinism_with_jitter():
    cfg = SimConfig(partitions=6, n_initial=2, startup_jitter_s=2, rebalance_jitter_s=1,
                    drain_max_s=120)
    rates = np.r_[np.full(30, 3000.0)]

    def once():
        loop = ControlLoop(Scripted({5.0: 4}, 2), None, 1.0, 0.0)
        return Simulator(cfg, rates, loop, seed=42).run()

    a, b = once(), once()
    assert a.timeseries.equals(b.timeseries)
    assert len(a.timeseries) > 30  # continued after the trace to drain backlog
    assert a.timeseries.lag.iloc[-1] < 1


def test_partition_weights_create_hot_partition():
    w = (3.0,) + (1.0,) * 11  # partition 0 gets 3/14 of traffic
    # 12 consumers, 1 partition each: hot partition needs 3000*3/14 = 643 < 1000 -> ok.
    assert run(3000, 120, n=12, partition_weights=w).timeseries.lag.max() < 300
    # At 6000 eps the hot partition needs 1286 > 1000 -> lag grows ~286/s.
    ts = run(6000, 200, n=12, partition_weights=w).timeseries
    assert lag_slope(ts, 20, 200) == pytest.approx(6000 * 3 / 14 - 1000, rel=0.03)


def test_helpers():
    assert waterfill([1.0, 5.0, 10.0], 9.0) == pytest.approx([1.0, 4.0, 4.0])
    assert sum(waterfill([2.0, 2.0], 10.0)) == pytest.approx(4.0)
    v, w = np.array([1.0, 2.0, 3.0, 4.0]), np.array([1.0, 1.0, 1.0, 97.0])
    assert weighted_quantile(v, w, 0.5) == 4.0 and weighted_quantile(v, w, 0.02) == 2.0
