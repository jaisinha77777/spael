"""Online conformal prediction intervals around any point predictor.

At every update the wrapper records the base predictor's forecast for the configured
horizon ``H``. When the target time arrives, it stores the signed residual
``actual − point``. The interval for a new forecast is::

    [point + q_lo, point + q_hi]

where ``q_lo`` and ``q_hi`` are finite-sample-corrected empirical quantiles (levels
δ/2 and 1−δ/2) of the last ``window`` residuals. Separate tails let the interval be
asymmetric: rate residuals around bursts are skewed upward.

If the residuals were exchangeable, coverage would be at least 1−δ. Rate series are
not exchangeable around bursts, so the wrapper logs **empirical coverage**, which
the evaluation reports. An optional adaptive step (ACI, Gibbs & Candès 2021) shifts
the working miscoverage level online by ``aci_eta * (δ − miss)``. It is off by
default (``aci_eta = 0``).

Until ``min_residuals`` residuals have been collected, forecasts are returned
point-only with ``coverage=None``, so callers can tell they are uncalibrated.
"""

from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass

import numpy as np

from core.interfaces import Forecast, Observation, Predictor


@dataclass
class _Pending:
    target_t: float
    point: float
    lower: float
    upper: float
    calibrated: bool


class ConformalPredictor:
    """Wrap a point :class:`~core.interfaces.Predictor` with online conformal intervals.

    Args:
        base: any point predictor.
        horizon_s: horizon whose residuals are tracked (normally the controller lead time).
        coverage: nominal coverage 1−δ.
        window: number of most recent residuals used for the quantiles.
        min_residuals: residuals required before intervals are produced.
        aci_eta: adaptive-conformal step size (0 disables it).
    """

    def __init__(
        self,
        base: Predictor,
        horizon_s: float,
        coverage: float = 0.9,
        window: int = 300,
        min_residuals: int = 30,
        aci_eta: float = 0.0,
    ) -> None:
        if not 0 < coverage < 1:
            raise ValueError("coverage must be in (0, 1)")
        self.base = base
        self.horizon_s = horizon_s
        self.coverage = coverage
        self.min_residuals = min_residuals
        self.aci_eta = aci_eta
        self._delta_t = 1 - coverage
        self.residuals: deque[float] = deque(maxlen=window)
        self._pending: deque[_Pending] = deque()
        self.n_evaluated = 0
        self.n_covered = 0

    # -- Predictor protocol ---------------------------------------------------------

    def update(self, obs: Observation) -> None:
        """Ingest an observation, score matured forecasts, then queue a new one."""
        t, actual = float(obs["t"]), float(obs["input_rate"])
        while self._pending and self._pending[0].target_t <= t + 1e-9:
            p = self._pending.popleft()
            self.residuals.append(actual - p.point)
            if p.calibrated:
                miss = not (p.lower <= actual <= p.upper)
                self.n_evaluated += 1
                self.n_covered += not miss
                if self.aci_eta > 0:
                    delta = 1 - self.coverage
                    self._delta_t += self.aci_eta * (delta - float(miss))
                    self._delta_t = min(max(self._delta_t, 1e-3), 0.5)
        self.base.update(obs)
        f = self.forecast(self.horizon_s)
        self._pending.append(
            _Pending(t + self.horizon_s, f.point, f.lower, f.upper, f.coverage is not None)
        )

    def forecast(self, horizon_s: float) -> Forecast:
        """Interval forecast. Calibration applies to the configured ``horizon_s``."""
        f = self.base.forecast(horizon_s)
        n = len(self.residuals)
        if n < self.min_residuals:
            return Forecast(horizon_s, f.point, f.point, f.point, coverage=None)
        r = np.sort(np.fromiter(self.residuals, float, n))
        tail = self._delta_t / 2
        k_hi = min(n, math.ceil((n + 1) * (1 - tail)))
        k_lo = max(1, math.floor((n + 1) * tail))
        lower = max(0.0, min(f.point, f.point + r[k_lo - 1]))
        upper = max(f.point, f.point + r[k_hi - 1])
        return Forecast(horizon_s, f.point, lower, upper, coverage=self.coverage)

    # -- diagnostics ------------------------------------------------------------------

    @property
    def empirical_coverage(self) -> float | None:
        """Fraction of calibrated intervals so far that contained the realised rate."""
        return self.n_covered / self.n_evaluated if self.n_evaluated else None
