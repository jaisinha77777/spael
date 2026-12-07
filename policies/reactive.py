"""Reactive baseline (HPA/KEDA-style): acts only on current lag, latency and utilisation."""

from __future__ import annotations

import math

from core.interfaces import Forecast, Observation


class ReactivePolicy:
    """Threshold autoscaler with cooldowns.

    * **Scale up** when ``lag > lag_hi`` or ``p95 > slo_ms · theta``, to
      ``max(N + 1, ceil(N · cpu_util / u_target))`` (HPA's proportional rule), at most
      once per ``cooldown_up_s``.
    * **Scale down** by one when ``cpu_util < u_lo`` for ``down_window`` consecutive
      decisions and lag ≤ lag_hi, at most once per ``cooldown_down_s``.
    * The output is clipped to ``[n_min, partitions]``. Like HPA/KEDA, the policy knows the
      partition-count cap but not the range-assignment capacity steps.

    Time is taken from ``obs["t"]``, so the policy is pure and deterministic.
    """

    def __init__(
        self,
        partitions: int,
        n_min: int,
        n_initial: int,
        slo_ms: float,
        lag_hi: float = 2000.0,
        theta: float = 0.8,
        u_lo: float = 0.4,
        u_target: float = 0.7,
        down_window: int = 3,
        cooldown_up_s: float = 15.0,
        cooldown_down_s: float = 60.0,
    ) -> None:
        self.P, self.n_min = partitions, n_min
        self.n = max(n_min, min(partitions, n_initial))
        self.slo_ms, self.lag_hi, self.theta = slo_ms, lag_hi, theta
        self.u_lo, self.u_target, self.down_window = u_lo, u_target, down_window
        self.cooldown_up_s, self.cooldown_down_s = cooldown_up_s, cooldown_down_s
        self._last_up = -math.inf
        self._last_change = -math.inf
        self._low_count = 0

    def decide(self, obs: Observation, forecast: Forecast | None) -> int:
        """Return the target N (the forecast is ignored)."""
        t, n = obs["t"], self.n
        hot = obs["lag"] > self.lag_hi or obs["p95_latency_ms"] > self.slo_ms * self.theta
        if hot:
            self._low_count = 0
            if t - self._last_up >= self.cooldown_up_s and n < self.P:
                prop = math.ceil(n * obs["cpu_util"] / self.u_target) if n else 1
                self.n = min(self.P, max(n + 1, prop))
                self._last_up = self._last_change = t
            return self.n
        self._low_count = self._low_count + 1 if obs["cpu_util"] < self.u_lo else 0
        if (
            self._low_count >= self.down_window
            and t - self._last_change >= self.cooldown_down_s
            and n > self.n_min
        ):
            self.n = n - 1
            self._last_change = t
            self._low_count = 0
        return self.n
