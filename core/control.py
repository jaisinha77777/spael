"""Control loop shared by the simulator (Mode A) and the Kafka testbed (Mode B).

Both modes call :meth:`ControlLoop.step` once per metrics tick (1 s) with the latest
:class:`~core.interfaces.Observation`. The loop feeds the predictor on every tick, and
every ``decision_interval_s`` it asks the policy for a target consumer count. Since
both modes use this class, they run the same predictor and policy code.
"""

from __future__ import annotations

from core.interfaces import Forecast, Observation, Policy, Predictor


class ControlLoop:
    """Predictor update every tick; policy decision every ``decision_interval_s``.

    Args:
        policy: the scaling policy.
        predictor: optional rate predictor (``None`` for purely reactive/static policies).
        decision_interval_s: seconds between decisions.
        horizon_s: forecast horizon passed to ``predictor.forecast`` (the lead time).
    """

    def __init__(
        self,
        policy: Policy,
        predictor: Predictor | None,
        decision_interval_s: float,
        horizon_s: float,
    ) -> None:
        self.policy = policy
        self.predictor = predictor
        self.decision_interval_s = decision_interval_s
        self.horizon_s = horizon_s
        self.last_decision_t: float | None = None
        self.last_forecast: Forecast | None = None
        self.n_decisions = 0

    def step(self, obs: Observation) -> int | None:
        """Ingest one observation and return a target N if a decision is due, else None."""
        if self.predictor is not None:
            self.predictor.update(obs)
        t = float(obs["t"])
        due = (
            self.last_decision_t is None
            or t - self.last_decision_t >= self.decision_interval_s - 1e-9
        )
        if not due:
            return None
        self.last_decision_t = t
        forecast = self.predictor.forecast(self.horizon_s) if self.predictor else None
        self.last_forecast = forecast
        self.n_decisions += 1
        return int(self.policy.decide(obs, forecast))
