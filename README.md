# Uncertainty-Aware Predictive Autoscaling for Kafka Stream Processing

Research prototype (B.E. CSE – Data Science, RV College of Engineering).

**Question:** can a Kafka consumer group add capacity *before* a burst arrives, so
latency never starts to rise, without wasting resources?

> Status: **Phase 2 (workloads + predictors) complete.** No autoscaling experiments have
> been run yet. Policy results: `TODO: not yet measured`.

## Quickstart (implemented so far)

```bash
# SYNTHETIC traces -> workloads/traces/<stem>.csv, .json (params, seed), .png
uv run aas trace gen --type burst --seed 1                 # 60 s precursor (default)
uv run aas trace gen --type burst --seed 1 --precursor-s 0 # pure step: unpredictable
uv run aas trace gen --type multi_burst --seed 1

# Predictor evaluation (MAE, MAPE, conformal coverage and width) -> results/<run_id>/
uv run aas predict eval --workers 8
```

Trace types: `stable`, `ramp`, `burst`, `periodic`, `multi_burst`. Defaults are in
`configs/traces.yaml`. A burst with `precursor_s = 0` is a pure step: no forecaster can
anticipate its onset, and results on those traces are reported separately.

Predictors (`predictors/`): `LastValue`, `EWMA`, `HoltLinear` (optionally damped),
`LinearAR` (direct h-step ridge on differenced lags). Any of them can be wrapped in
`ConformalPredictor`, an online, asymmetric, finite-sample-corrected split-conformal
interval with optional adaptive conformal (ACI) updating, which logs its empirical
coverage. The optional `GBMQuantile` predictor is not implemented.

## Setup

Requires [uv](https://docs.astral.sh/uv/) and Python 3.11–3.13 (3.12 pinned). The
Kafka testbed (Phase 5) also needs Docker.

```bash
uv sync                      # core + dev tools
uv sync --extra testbed      # + confluent-kafka, psutil, prometheus-client
uv run aas --help
uv run pytest
uv run ruff check .
```

## Layout

| Dir | Purpose |
|---|---|
| `core/` | Shared interfaces (`Observation`, `Forecast`, `Predictor`, `Policy`), config, CLI |
| `workloads/` | Synthetic trace generators; `traces/` holds example seed-1 traces |
| `predictors/` | Rate forecasters, conformal intervals, `evaluate.py` |
| `policies/` | Static, reactive, predictive and proposed controllers (Phase 4) |
| `sim/` | Discrete-event simulator, Mode A (Phase 3) |
| `testbed/` | Real Kafka producer, consumers, scaler, Mode B (Phase 5) |
| `calibration/` | Capacity and delay calibration (Phase 5) |
| `eval/` | Metrics, statistics, plots, `PREREGISTRATION.md` |
| `configs/` | Experiment YAMLs (`base.yaml` holds the shared defaults) |
| `results/` | Raw outputs, one folder per run id (gitignored) |
| `reports/` | Generated from `results/` only |

The SLO, metrics, hypotheses and statistical tests are fixed in
[`eval/PREREGISTRATION.md`](eval/PREREGISTRATION.md).

## Known limitations

To be completed as the project progresses. Already known: all traces are synthetic, Kafka
runs on a single node, the capacity model is linear, partition skew is possible, and a burst
with no precursor cannot be predicted by any forecaster.
