"""Point forecasters for the input rate.

Each predictor ingests one :class:`~core.interfaces.Observation` per tick (normally
1 s) and forecasts ``horizon_s`` ahead. The tick length is inferred from the
observation timestamps, and the horizon is converted to whole steps
(``h = max(1, round(horizon_s / dt))``). Point predictors return a degenerate
interval (``lower == point == upper``, ``coverage=None``). Wrap them in
:class:`predictors.conformal.ConformalPredictor` to get calibrated intervals.
"""

from __future__ import annotations

from collections import deque

import numpy as np

from core.interfaces import Forecast, Observation


class _PointPredictor:
    """Common bookkeeping: tick-length estimate and horizon-to-steps conversion."""

    def __init__(self) -> None:
        self._last_t: float | None = None
        self._dt: float = 1.0
        self.n_updates = 0
        self._cache: tuple[tuple[int, float], Forecast] | None = None
        """Forecast cached per (tick, horizon); refitting is the costly part of LinearAR."""

    def update(self, obs: Observation) -> None:
        """Ingest one observation; only ``t`` and ``input_rate`` are used."""
        t = float(obs["t"])
        if self._last_t is not None and t > self._last_t:
            gap = t - self._last_t
            self._dt = gap if self.n_updates == 1 else 0.9 * self._dt + 0.1 * gap
        self._last_t = t
        self.n_updates += 1
        self._ingest(float(obs["input_rate"]))

    def steps(self, horizon_s: float) -> int:
        """Convert a horizon in seconds to a whole number of ticks (at least 1)."""
        return max(1, round(horizon_s / self._dt))

    def forecast(self, horizon_s: float) -> Forecast:
        """Point forecast ``horizon_s`` ahead, clipped to be non-negative."""
        if self.n_updates == 0:
            raise RuntimeError("forecast() called before any update()")
        key = (self.n_updates, horizon_s)
        if self._cache is None or self._cache[0] != key:
            p = max(0.0, self._predict(self.steps(horizon_s)))
            self._cache = (key, Forecast(horizon_s=horizon_s, point=p, lower=p, upper=p))
        return self._cache[1]

    def _ingest(self, x: float) -> None:
        raise NotImplementedError

    def _predict(self, h: int) -> float:
        raise NotImplementedError


class LastValue(_PointPredictor):
    """Naive forecast: the most recent observed rate."""

    def __init__(self) -> None:
        super().__init__()
        self.last = 0.0

    def _ingest(self, x: float) -> None:
        self.last = x

    def _predict(self, h: int) -> float:
        return self.last


class EWMA(_PointPredictor):
    """Exponentially weighted moving average (flat forecast at the smoothed level)."""

    def __init__(self, alpha: float = 0.3) -> None:
        super().__init__()
        if not 0 < alpha <= 1:
            raise ValueError("alpha must be in (0, 1]")
        self.alpha = alpha
        self.level: float | None = None

    def _ingest(self, x: float) -> None:
        self.level = x if self.level is None else self.alpha * x + (1 - self.alpha) * self.level

    def _predict(self, h: int) -> float:
        assert self.level is not None
        return self.level


class HoltLinear(_PointPredictor):
    """Holt's double exponential smoothing (level + trend). Extrapolates ramps.

    ``phi`` < 1 damps the trend so that long horizons do not overshoot.
    """

    def __init__(self, alpha: float = 0.5, beta: float = 0.1, phi: float = 1.0) -> None:
        super().__init__()
        self.alpha, self.beta, self.phi = alpha, beta, phi
        self.level: float | None = None
        self.trend = 0.0

    def _ingest(self, x: float) -> None:
        if self.level is None:
            self.level = x
            return
        prev = self.level
        self.level = self.alpha * x + (1 - self.alpha) * (prev + self.phi * self.trend)
        self.trend = self.beta * (self.level - prev) + (1 - self.beta) * self.phi * self.trend

    def _predict(self, h: int) -> float:
        assert self.level is not None
        damp = float(h) if self.phi == 1.0 else sum(self.phi**i for i in range(1, h + 1))
        return self.level + damp * self.trend


class LinearAR(_PointPredictor):
    """Direct h-step ridge regression on the last ``k`` lags.

    The features and the target are expressed relative to the current value
    (``x[t-i] - x[t]`` → ``x[t+h] - x[t]``), so the model learns changes rather than
    levels and transfers across rate scales. It is refitted on a sliding window of
    ``window`` points at each forecast, and falls back to the last value until there
    is enough history.
    """

    def __init__(self, k: int = 10, ridge: float = 1.0, window: int = 300) -> None:
        super().__init__()
        self.k, self.ridge, self.window = k, ridge, window
        self.hist: deque[float] = deque(maxlen=window)

    def _ingest(self, x: float) -> None:
        self.hist.append(x)

    def _predict(self, h: int) -> float:
        y = np.asarray(self.hist)
        n, k = len(y), self.k
        n_train = n - h - (k - 1)
        if n_train < 2 * k:
            return float(y[-1])
        scale = float(np.std(y)) + 1.0
        z = y / scale
        idx = np.arange(k - 1, k - 1 + n_train)
        lags = np.stack([z[idx - j] for j in range(1, k)], axis=1) - z[idx, None]
        X = np.column_stack([np.ones(n_train), lags])  # noqa: N806
        target = z[idx + h] - z[idx]
        reg = self.ridge * np.eye(X.shape[1])
        reg[0, 0] = 0.0  # do not penalise the intercept
        w = np.linalg.solve(X.T @ X + reg, X.T @ target)
        cur = np.array([1.0, *(z[n - 1 - j] - z[n - 1] for j in range(1, k))])
        return float((z[-1] + cur @ w) * scale)
