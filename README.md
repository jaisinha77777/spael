# Uncertainty-Aware Predictive Autoscaling for Kafka Stream Processing

Research prototype (B.E. CSE – Data Science, RV College of Engineering).

**Question:** can a Kafka consumer group add capacity *before* a burst arrives, so
latency never starts to rise, without wasting resources?

> Status: **Phase 1 (skeleton + preregistration).** No experiments have been run yet.
> Results: `TODO: not yet measured`.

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
| `workloads/` | Synthetic trace generators (Phase 2) |
| `predictors/` | Rate forecasters + conformal intervals (Phase 2) |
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
