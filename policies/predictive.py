"""Predictive (point) baseline: provision for the point forecast at the lead time."""

from __future__ import annotations

import math

from core.interfaces import Forecast, Observation


class PredictivePointPolicy:
    """``N = ceil(λ̂(t+H) / c)``, clipped to ``[n_min, partitions]``.

    It uses the point forecast only, with no backlog term, no hysteresis, no cost model
    and naive capacity ``N · c``. ``horizon_s`` is the lead time the control loop
    forecasts at.
    """

    def __init__(
        self, partitions: int, n_min: int, capacity_eps: float, horizon_s: float
    ) -> None:
        self.P, self.n_min, self.c, self.horizon_s = partitions, n_min, capacity_eps, horizon_s

    def decide(self, obs: Observation, forecast: Forecast | None) -> int:
        """Return the target N for the forecast rate (current rate if no forecast)."""
        rate = forecast.point if forecast is not None else obs["input_rate"]
        return max(self.n_min, min(self.P, math.ceil(rate / self.c)))
