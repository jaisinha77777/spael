"""Unit tests for every policy rule: cap, useful sizes, lead time, uncertainty, cost,
hysteresis, the no-cost risk threshold, and the reactive/predictive baselines."""

import random
from dataclasses import replace

import pytest

from core.capacity import effective_capacity, useful_sizes
from core.interfaces import Forecast, Observation
from policies.predictive import PredictivePointPolicy
from policies.proposed import ProposedConfig, ProposedPolicy
from policies.reactive import ReactivePolicy

P, C = 12, 1000.0


def obs(t=0.0, rate=1000.0, lag=0, p95=10.0, active=2, cpu=0.5) -> Observation:
    return Observation(t=t, input_rate=rate, lag=lag, p95_latency_ms=p95,
                       active_consumers=active, cpu_util=cpu)


def fc(point, lower=None, upper=None, cov=0.9, h=13.0) -> Forecast:
    if lower is None:
        return Forecast(h, point, point, point, None)
    return Forecast(h, point, lower, upper, cov)


def proposed(n0=2, **kw) -> ProposedPolicy:
    base = ProposedConfig(partitions=P, capacity_eps=C, beta=0.0, gamma=0.0)
    return ProposedPolicy(replace(base, **kw), n0)


# ---- capacity -----------------------------------------------------------------------

def test_useful_sizes():
    assert useful_sizes(12) == [1, 2, 3, 4, 6, 12]
    assert useful_sizes(8) == [1, 2, 3, 4, 8]
    assert useful_sizes(6) == [1, 2, 3, 6]
    caps = [effective_capacity(12, n, 1.0) for n in useful_sizes(12)]
    assert caps == sorted(set(caps))


# ---- partition cap + useful sizes -----------------------------------------------

def test_cap_aware_never_picks_wasted_sizes_and_never_exceeds_p():
    pol = proposed(use_uncertainty=False, use_hysteresis=False)
    assert pol.decide(obs(), fc(6500)) == 12  # 7..11 give only 6000
    assert pol.decide(obs(), fc(5500)) == 6
    rng = random.Random(0)
    for _ in range(300):
        n = pol.decide(obs(lag=rng.randint(0, 50000)), fc(rng.uniform(0, 30000)))
        assert n in useful_sizes(P)


def test_partition_cap_hit_logged():
    pol = proposed(use_uncertainty=False)
    assert pol.decide(obs(t=5.0), fc(20000)) == 12
    assert pol.cap_hits == 1
    assert pol.events[0]["kind"] == "PARTITION_CAP_HIT" and pol.events[0]["t"] == 5.0
    pol.decide(obs(t=10.0), fc(3000))
    assert pol.cap_hits == 1


def test_no_cap_ablation_uses_naive_capacity_and_may_exceed_p():
    pol = proposed(cap_aware=False, use_uncertainty=False)
    assert pol.decide(obs(), fc(6500)) == 7
    assert pol.decide(obs(), fc(20000)) == 20
    assert pol.cap_hits == 0


# ---- lead time ------------------------------------------------------------------

def test_lead_time_horizon():
    pol = proposed(startup_delay_s=5, rebalance_delay_s=3, decision_interval_s=5)
    assert pol.horizon_s == 13
    assert proposed(use_lead_time=False, decision_interval_s=5).horizon_s == 5


# ---- uncertainty ----------------------------------------------------------------

def test_uncertainty_provisions_for_upper_tail():
    f = fc(5000, 4000, 7000)
    assert proposed(use_uncertainty=False).decide(obs(), f) == 6
    assert proposed().decide(obs(), f) == 12  # risk(6) = P(demand > 6000) ~ 0.18


def test_uncalibrated_forecast_falls_back_to_point():
    assert proposed().decide(obs(), fc(5000)) == 6


def test_risk_split_normal_matches_quantiles():
    f = fc(5000, 4000, 7000, cov=0.9)
    assert ProposedPolicy._risk(7000, f, 5000, True) == pytest.approx(0.05, abs=1e-9)
    assert ProposedPolicy._risk(4000, f, 5000, True) == pytest.approx(0.95, abs=1e-9)
    assert ProposedPolicy._risk(5000, f, 5000, True) == pytest.approx(0.5)
    assert ProposedPolicy._risk(4999, f, 5000, False) == 1.0


def test_backlog_drain_term_adds_capacity():
    # Point 2500 alone needs 3; lag 60000 over a 30 s drain window adds 2000 eps -> 6.
    pol = proposed(use_uncertainty=False, drain_window_s=30)
    assert pol.decide(obs(lag=0), fc(2500)) == 3
    assert pol.decide(obs(lag=60000), fc(2500)) == 6


# ---- cost objective -------------------------------------------------------------

def test_cost_is_argmin_of_j():
    pol = proposed(n0=4, beta=0.05, gamma=0.2)
    f = fc(5000, 4000, 7000)
    pol.decide(obs(), f)
    d = pol.log[-1]
    assert d.n_chosen == min(d.costs, key=d.costs.get)
    j6 = 1.0 * 5 * pol.penalty(6, f, 5000, 0.0, True) + 0.05 * 5 * 6 + 0.2 * 3
    assert d.costs[6] == pytest.approx(j6)
    j4 = 1.0 * 5 * pol.penalty(4, f, 5000, 0.0, True) + 0.05 * 5 * 4  # no move: no gamma
    assert d.costs[4] == pytest.approx(j4)


def test_penalty_values():
    pol = proposed()
    # Deterministic: probability 1 plus the unmet demand in consumers.
    assert pol.penalty(2, fc(5000), 5000, 0.0, False) == pytest.approx(1 + 3000 / C)
    assert pol.penalty(12, fc(5000), 5000, 0.0, False) == 0.0
    # Split normal: shortfall above the point matches the analytic normal formula.
    f = fc(5000, 4000, 7000, cov=0.9)
    sd = 2000 / 1.6448536269514722
    a = (6000 - 5000) / sd
    from statistics import NormalDist
    nd = NormalDist()
    analytic = sd * nd.pdf(a) - 1000 * (1 - nd.cdf(a))
    assert ProposedPolicy._expected_shortfall(6000, f, 5000, True) == pytest.approx(
        analytic, rel=0.01)
    # Monotone non-increasing in N even when every N is overloaded.
    pens = [pol.penalty(n, fc(50000), 50000, 0.0, False) for n in useful_sizes(P)]
    assert pens == sorted(pens, reverse=True) and pens[-1] > 1


def test_overload_picks_max_capacity_even_without_resource_or_move_costs():
    pol = proposed(use_uncertainty=False)  # beta = gamma = 0 in this helper
    assert pol.decide(obs(), fc(20000)) == 12


def test_higher_resource_weight_chooses_fewer_consumers():
    f = fc(5000, 4000, 7000)
    cheap = proposed(beta=0.0).decide(obs(), f)
    pricey = proposed(beta=0.2).decide(obs(), f)
    assert pricey < cheap


def test_scaling_overhead_prevents_marginal_moves():
    f = fc(5000, 4000, 7000)
    pol = proposed(n0=6)
    j6 = 5 * pol.penalty(6, f, 5000, 0.0, True)  # staying at 6 (about 1.7)
    assert 1.0 < j6 < 2.5
    # Moving to 12 removes the penalty but costs gamma * 3 s of rebalance stall.
    assert proposed(n0=6, beta=0.0, gamma=0.9 * j6 / 3).decide(obs(), f) == 12
    assert proposed(n0=6, beta=0.0, gamma=1.1 * j6 / 3).decide(obs(), f) == 6


def test_no_cost_ablation_uses_risk_threshold():
    f = fc(5000, 4000, 7000)  # upper = 7000 at delta/2 = 0.05
    assert proposed(use_cost=False).decide(obs(), f) == 12   # need cap >= 7000
    assert proposed(use_cost=False, risk_threshold=0.5).decide(obs(), f) == 6


# ---- hysteresis -----------------------------------------------------------------

def test_hysteresis_waits_k_low_decisions():
    pol = proposed(n0=12, hysteresis_k=3, use_uncertainty=False)
    outs = [pol.decide(obs(t=5.0 * i), fc(1500)) for i in range(4)]
    assert outs == [12, 12, 2, 2]


def test_hysteresis_never_scales_down_with_lag():
    pol = proposed(n0=12, hysteresis_k=2, use_uncertainty=False, drain_window_s=1e9)
    outs = [pol.decide(obs(rate=1500, lag=5000), fc(1500)) for _ in range(5)]
    assert outs == [12] * 5
    assert pol.decide(obs(rate=1500, lag=0), fc(1500)) == 12  # streak restarts
    assert pol.decide(obs(rate=1500, lag=0), fc(1500)) == 2


def test_hysteresis_streak_resets_on_up_and_scale_up_is_immediate():
    pol = proposed(n0=12, hysteresis_k=2, use_uncertainty=False)
    pol.decide(obs(), fc(1500))
    assert pol.decide(obs(), fc(9000)) == 12  # wants 12: streak reset
    assert pol.decide(obs(), fc(1500)) == 12
    assert pol.decide(obs(), fc(1500)) == 2
    assert pol.decide(obs(), fc(9000)) == 12  # up immediately


def test_no_hysteresis_scales_down_immediately():
    assert proposed(n0=12, use_hysteresis=False, use_uncertainty=False).decide(
        obs(), fc(1500)) == 2


# ---- baselines -----------------------------------------------------------------

def test_predictive_point():
    pol = PredictivePointPolicy(P, 1, C, horizon_s=13)
    assert pol.decide(obs(), fc(6500, 6000, 9000)) == 7  # naive: point only, not cap-aware
    assert pol.decide(obs(), fc(50000)) == 12
    assert pol.decide(obs(rate=800), None) == 1


def test_reactive_up_cooldown_down():
    pol = ReactivePolicy(P, 1, 2, slo_ms=500, lag_hi=2000, cooldown_up_s=15,
                         cooldown_down_s=60, down_window=3, u_lo=0.4, u_target=0.7)
    assert pol.decide(obs(t=0, lag=5000, cpu=1.0), None) == 3  # max(N+1, ceil(2*1/0.7))
    assert pol.decide(obs(t=5, lag=9000, cpu=1.0), None) == 3  # cooldown
    assert pol.decide(obs(t=15, lag=9000, cpu=1.0), None) == 5  # ceil(3/0.7)
    assert pol.decide(obs(t=20, p95=450, cpu=0.6), None) == 5  # p95 > 0.8*SLO, cooldown
    lows = [pol.decide(obs(t=t, cpu=0.1), None) for t in (40, 45, 50, 75, 80, 85, 90)]
    assert lows == [5, 5, 5, 4, 4, 4, 4]  # 3 low decisions + 60 s since last change


def test_all_cap_aware_policies_stay_in_bounds():
    rng = random.Random(1)
    pols = [proposed(), proposed(use_cost=False), proposed(use_hysteresis=False),
            PredictivePointPolicy(P, 1, C, 13),
            ReactivePolicy(P, 1, 1, slo_ms=500, cooldown_up_s=0, cooldown_down_s=0)]
    for i in range(500):
        o = obs(t=5.0 * i, rate=rng.uniform(0, 30000), lag=rng.randint(0, 10**6),
                p95=rng.uniform(0, 5000), cpu=rng.uniform(0, 1))
        p = rng.uniform(0, 30000)
        f = fc(p, max(0, p - rng.uniform(0, 5000)), p + rng.uniform(0, 5000))
        for pol in pols:
            assert 1 <= pol.decide(o, f) <= P
