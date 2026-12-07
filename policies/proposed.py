"""Proposed controller: uncertainty-, delay-, partition- and cost-aware autoscaling.

Each decision:

1. **Lead time.** The control loop forecasts at ``H = startup + rebalance + decision
   interval`` (``use_lead_time``). With it switched off, ``H = decision interval``.
2. **Demand distribution.** The forecast interval ``[lower, upper]`` at nominal coverage
   1−δ is read as a split normal around the point forecast, with
   ``σ_hi = (upper − point) / z`` and ``σ_lo = (point − lower) / z``, where
   ``z = Φ⁻¹(1 − δ/2)``. With ``use_uncertainty`` off, or when no interval exists, demand
   is the point forecast, deterministically.
3. **Required capacity.** To serve the forecast rate and also drain the current lag within
   ``drain_window_s``, the group needs ``cap(N) ≥ λ + lag / drain_window_s``. So
   ``risk(N) = P(λ > cap(N) − lag / drain_window_s)``.
4. **Partition awareness** (``cap_aware``). ``cap(N) = c · P / ceil(P/N)``, candidates
   are restricted to the useful sizes (1, 2, 3, 4, 6, 12 for P = 12), and N ≤ P. If
   even N = P cannot cover the upper demand, a ``PARTITION_CAP_HIT`` is logged. With it
   off, ``cap(N) = N · c`` and N may exceed P (extra consumers sit idle).
5. **Choice.** With ``use_cost``, the controller picks
   ``argmin_N J(N) = α·Δ·penalty(N) + β·Δ·N + γ·rebalance_s·[N ≠ N_now]``, where Δ is the
   decision interval and ``penalty(N) = risk(N) + E[(D − cap'(N))⁺] / c``. The second
   term is the expected unmet demand, in consumers, with ``cap' = cap − drain``. It keeps
   the penalty decreasing in N even when every candidate is certain to violate, so an
   overload never collapses to a tie. Units: α per expected violation-second, β per
   consumer-second, γ per second of rebalance stall. With ``use_cost`` off, the
   controller picks the smallest candidate with ``risk(N) ≤ δ/2``, which equals
   provisioning at the upper quantile.
6. **Hysteresis** (``use_hysteresis``). Scale-up is immediate. Scale-down happens only
   after K consecutive decisions that want fewer consumers, and never while the lag
   exceeds ``lag_tolerance_s`` of input.

The policy is a pure function of its inputs and internal counters: no I/O, no Kafka.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from statistics import NormalDist
from typing import Any

from core.capacity import effective_capacity, useful_sizes
from core.interfaces import Forecast, Observation

_N01 = NormalDist()
_GRID = 400
_Z_GRID = [_N01.inv_cdf((i + 0.5) / _GRID) for i in range(_GRID)]


@dataclass
class ProposedConfig:
    """Parameters of :class:`ProposedPolicy` (all from YAML)."""

    partitions: int
    capacity_eps: float
    n_min: int = 1
    decision_interval_s: float = 5.0
    startup_delay_s: float = 5.0
    rebalance_delay_s: float = 3.0
    drain_window_s: float = 30.0
    alpha: float = 1.0
    beta: float = 0.05
    gamma: float = 0.2
    risk_threshold: float | None = None
    """Risk bound for the no-cost rule. ``None`` means δ/2 taken from the forecast."""
    hysteresis_k: int = 3
    lag_tolerance_s: float = 0.1
    max_consumers_uncapped: int | None = None
    """Upper bound on N when ``cap_aware`` is off (default 4P)."""
    use_uncertainty: bool = True
    use_lead_time: bool = True
    cap_aware: bool = True
    use_hysteresis: bool = True
    use_cost: bool = True


@dataclass
class Decision:
    """Diagnostics of one decision (kept for tests and logging)."""

    t: float
    n_now: int
    n_chosen: int
    n_returned: int
    demand_point: float
    demand_upper: float
    drain_rate: float
    cap_hit: bool
    costs: dict[int, float] = field(default_factory=dict)


class ProposedPolicy:
    """The proposed controller. Ablations are the ``use_*``/``cap_aware`` switches."""

    def __init__(self, cfg: ProposedConfig, n_initial: int) -> None:
        self.cfg = cfg
        self.n = n_initial
        self.cap_hits = 0
        self.log: list[Decision] = []
        self.events: list[dict[str, Any]] = []
        self._low_streak = 0

    # ---------------------------------------------------------------- lead time

    @property
    def horizon_s(self) -> float:
        """Forecast horizon H: scaling delay plus decision interval, or interval only."""
        c = self.cfg
        if c.use_lead_time:
            return c.startup_delay_s + c.rebalance_delay_s + c.decision_interval_s
        return c.decision_interval_s

    # ---------------------------------------------------------------- capacity

    def capacity(self, n: int) -> float:
        """Group capacity for N consumers under this policy's capacity model."""
        c = self.cfg
        if c.cap_aware:
            return effective_capacity(c.partitions, n, c.capacity_eps)
        return n * c.capacity_eps

    def candidates(self, need_n: int) -> list[int]:
        """Consumer counts the controller may choose from."""
        c = self.cfg
        if c.cap_aware:
            return [n for n in useful_sizes(c.partitions) if n >= c.n_min]
        hi = c.max_consumers_uncapped or 4 * c.partitions
        return list(range(c.n_min, max(c.n_min, min(hi, need_n + 3)) + 1))

    # ---------------------------------------------------------------- risk

    @staticmethod
    def _risk(threshold: float, f: Forecast | None, point: float, use_unc: bool) -> float:
        """P(demand > threshold) under the split-normal reading of the forecast."""
        if not use_unc or f is None or f.coverage is None or f.upper <= f.lower:
            return 1.0 if point > threshold else 0.0
        z = _N01.inv_cdf(1 - (1 - f.coverage) / 2)
        if threshold >= point:
            sd = (f.upper - point) / z
            return 0.0 if sd <= 0 else 1 - _N01.cdf((threshold - point) / sd)
        sd = (point - f.lower) / z
        return 1.0 if sd <= 0 else 1 - _N01.cdf((threshold - point) / sd)

    @staticmethod
    def _expected_shortfall(
        threshold: float, f: Forecast | None, point: float, use_unc: bool
    ) -> float:
        """E[max(0, D − threshold)] under the split normal (numerically, 400 quantiles)."""
        if not use_unc or f is None or f.coverage is None or f.upper <= f.lower:
            return max(0.0, point - threshold)
        z = _N01.inv_cdf(1 - (1 - f.coverage) / 2)
        s_hi, s_lo = (f.upper - point) / z, (point - f.lower) / z
        total = 0.0
        for i in range(_GRID):
            zq = _Z_GRID[i]
            x = point + (s_hi if zq > 0 else s_lo) * zq
            total += max(0.0, x - threshold)
        return total / _GRID

    def penalty(self, n: int, f: Forecast | None, point: float, drain: float, use_unc: bool
                ) -> float:
        """Expected SLO penalty for N: violation probability + expected unmet consumers."""
        k = self.capacity(n) - drain
        return (self._risk(k, f, point, use_unc)
                + self._expected_shortfall(k, f, point, use_unc) / self.cfg.capacity_eps)

    # ---------------------------------------------------------------- decide

    def decide(self, obs: Observation, forecast: Forecast | None) -> int:
        """Return the target consumer count for this decision."""
        c = self.cfg
        point = forecast.point if forecast is not None else obs["input_rate"]
        use_unc = c.use_uncertainty and forecast is not None and forecast.coverage is not None
        upper = forecast.upper if use_unc and forecast is not None else point
        drain = obs["lag"] / c.drain_window_s

        def risk(n: int) -> float:
            return self._risk(self.capacity(n) - drain, forecast, point, use_unc)

        need_n = math.ceil(max(upper + drain, 0.0) / c.capacity_eps)
        cands = self.candidates(need_n)
        cap_hit = upper + drain > self.capacity(max(cands))
        if c.cap_aware and cap_hit:
            self.cap_hits += 1
            self.events.append({"t": obs["t"], "kind": "PARTITION_CAP_HIT",
                                "required_eps": upper + drain,
                                "max_capacity_eps": self.capacity(max(cands))})

        costs: dict[int, float] = {}
        if c.use_cost:
            dt = c.decision_interval_s
            for n in cands:
                pen = self.penalty(n, forecast, point, drain, use_unc)
                costs[n] = (c.alpha * dt * pen + c.beta * dt * n
                            + c.gamma * c.rebalance_delay_s * (n != self.n))
            chosen = min(cands, key=lambda n: (costs[n], n))
        else:
            eps = c.risk_threshold
            if eps is None:
                eps = (1 - forecast.coverage) / 2 if use_unc and forecast is not None else 0.0
            ok = [n for n in cands if risk(n) <= eps + 1e-12]
            chosen = min(ok) if ok else max(cands)

        returned = chosen
        if chosen < self.n and c.use_hysteresis:
            lag_ok = obs["lag"] <= c.lag_tolerance_s * max(obs["input_rate"], 1.0)
            self._low_streak = self._low_streak + 1 if lag_ok else 0
            if self._low_streak < c.hysteresis_k:
                returned = self.n
            else:
                self._low_streak = 0
        elif chosen >= self.n:
            self._low_streak = 0

        self.log.append(Decision(obs["t"], self.n, chosen, returned, point, upper, drain,
                                 cap_hit, costs))
        self.n = returned
        return returned
