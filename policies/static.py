"""Static baseline: a fixed consumer count."""

from __future__ import annotations

from core.interfaces import Forecast, Observation


class StaticPolicy:
    """Always returns the same N, clipped to ``[n_min, partitions]``.

    Use it sized for the base rate (under-provisioned) or for the peak rate
    (over-provisioned).
    """

    def __init__(self, n: int, partitions: int, n_min: int = 1) -> None:
        self.n = max(n_min, min(partitions, n))

    def decide(self, obs: Observation, forecast: Forecast | None) -> int:
        """Return the fixed N."""
        return self.n
