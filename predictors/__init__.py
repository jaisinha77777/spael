"""Rate predictors and the conformal interval wrapper."""

from __future__ import annotations

from typing import Any

from core.interfaces import Predictor
from predictors.conformal import ConformalPredictor
from predictors.point import EWMA, HoltLinear, LastValue, LinearAR

POINT_PREDICTORS: dict[str, type] = {
    "last_value": LastValue,
    "ewma": EWMA,
    "holt": HoltLinear,
    "linear_ar": LinearAR,
}


def make_predictor(
    name: str,
    params: dict[str, Any] | None = None,
    conformal: dict[str, Any] | None = None,
) -> Predictor:
    """Build a point predictor by name, optionally wrapped in :class:`ConformalPredictor`.

    ``conformal`` must contain ``horizon_s`` and may set ``coverage``, ``window``,
    ``min_residuals`` and ``aci_eta``.
    """
    if name not in POINT_PREDICTORS:
        raise ValueError(f"Unknown predictor {name!r}; expected one of {list(POINT_PREDICTORS)}")
    base = POINT_PREDICTORS[name](**(params or {}))
    if conformal is None:
        return base
    return ConformalPredictor(base, **conformal)


__all__ = [
    "EWMA",
    "POINT_PREDICTORS",
    "ConformalPredictor",
    "HoltLinear",
    "LastValue",
    "LinearAR",
    "make_predictor",
]
