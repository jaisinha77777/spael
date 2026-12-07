"""Shared interfaces used by both the simulator (Mode A) and the Kafka testbed (Mode B).

Predictors and policies depend only on these types, so the exact same classes run
in both execution modes. Nothing in this module may import Kafka or simulator code.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol, TypedDict, runtime_checkable


class Observation(TypedDict):
    """One controller tick's view of the system (all values measured, not predicted)."""

    t: float
    """Wall/sim time in seconds since run start."""
    input_rate: float
    """Observed producer input rate over the last interval, events/sec."""
    lag: int
    """Total consumer-group lag summed over partitions, events."""
    p95_latency_ms: float
    """p95 end-to-end latency over the last interval, milliseconds."""
    active_consumers: int
    """Consumers currently assigned partitions and consuming."""
    cpu_util: float
    """Mean consumer CPU utilisation in [0, 1]."""


@dataclass(frozen=True)
class Forecast:
    """Rate forecast for time ``t + horizon_s``.

    ``lower`` and ``upper`` are the bounds of a central prediction interval with
    nominal coverage ``coverage`` (e.g. 0.9). For a point-only predictor,
    ``lower == point == upper`` and ``coverage`` is ``None``.
    """

    horizon_s: float
    point: float
    lower: float
    upper: float
    coverage: float | None = None

    def __post_init__(self) -> None:
        if not (self.lower <= self.point <= self.upper):
            raise ValueError(
                f"Forecast bounds must satisfy lower <= point <= upper, got "
                f"{self.lower} <= {self.point} <= {self.upper}"
            )
        if self.horizon_s < 0:
            raise ValueError(f"horizon_s must be non-negative, got {self.horizon_s}")
        if self.coverage is not None and not (0.0 < self.coverage < 1.0):
            raise ValueError(f"coverage must be in (0, 1), got {self.coverage}")

    @property
    def width(self) -> float:
        """Interval width ``upper - lower``."""
        return self.upper - self.lower


@runtime_checkable
class Predictor(Protocol):
    """Online short-term input-rate forecaster."""

    def update(self, obs: Observation) -> None:
        """Ingest one new observation (called once per controller tick)."""
        ...

    def forecast(self, horizon_s: float) -> Forecast:
        """Forecast the input rate ``horizon_s`` seconds ahead."""
        ...


@runtime_checkable
class Policy(Protocol):
    """Scaling policy: maps the current observation (and optional forecast) to a target N."""

    def decide(self, obs: Observation, forecast: Forecast | None) -> int:
        """Return the target number of consumers, already clipped to ``[N_min, P]``."""
        ...
