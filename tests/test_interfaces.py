import pytest

from core.interfaces import Forecast, Observation, Policy, Predictor


def _obs() -> Observation:
    return Observation(
        t=0.0, input_rate=1000.0, lag=0, p95_latency_ms=10.0, active_consumers=1, cpu_util=0.5
    )


def test_forecast_valid():
    f = Forecast(horizon_s=10, point=100, lower=80, upper=130, coverage=0.9)
    assert f.width == 50


@pytest.mark.parametrize(
    "kwargs",
    [
        dict(horizon_s=10, point=100, lower=120, upper=130),
        dict(horizon_s=10, point=100, lower=80, upper=90),
        dict(horizon_s=-1, point=1, lower=1, upper=1),
        dict(horizon_s=1, point=1, lower=0, upper=2, coverage=1.0),
    ],
)
def test_forecast_invalid(kwargs):
    with pytest.raises(ValueError):
        Forecast(**kwargs)


def test_protocols_are_structural():
    class Naive:
        def __init__(self) -> None:
            self.last = 0.0

        def update(self, obs: Observation) -> None:
            self.last = obs["input_rate"]

        def forecast(self, horizon_s: float) -> Forecast:
            return Forecast(horizon_s, self.last, self.last, self.last)

    class One:
        def decide(self, obs: Observation, forecast: Forecast | None) -> int:
            return 1

    p = Naive()
    p.update(_obs())
    assert isinstance(p, Predictor)
    assert isinstance(One(), Policy)
    assert p.forecast(5).point == 1000.0
