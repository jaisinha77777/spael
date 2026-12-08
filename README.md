# Uncertainty-Aware Predictive Autoscaling for Kafka Stream Processing

Research prototype (B.E. CSE – Data Science, RV College of Engineering).

**Question:** can a Kafka consumer group add capacity *before* a burst arrives, so
latency never starts to rise, without wasting resources?

> Status: **Phase 4 (policies + ablations) complete.** All policies run in the
> simulator, with untuned parameters and an uncalibrated system model. Multi-seed policy
> results: `TODO: not yet measured`.

Policies (`policies/`): `static` (base- and peak-sized), `reactive` (HPA/KEDA-style),
`predictive_point` (`ceil(λ̂(t+H)/c)`), and `proposed`. `proposed` has five ablation
switches: `use_uncertainty`, `use_lead_time`, `cap_aware`, `use_hysteresis` and
`use_cost`. Its docstring gives the decision rule step by step.

## Quickstart (implemented so far)

```bash
# SYNTHETIC traces -> workloads/traces/<stem>.csv, .json (params, seed), .png
uv run aas trace gen --type burst --seed 1                 # 60 s precursor (default)
uv run aas trace gen --type burst --seed 1 --precursor-s 0 # pure step: unpredictable
uv run aas trace gen --type multi_burst --seed 1

# Predictor evaluation (MAE, MAPE, conformal coverage and width) -> results/<run_id>/
uv run aas predict eval --workers 8

# One simulator run: every policy in the config, one trace, one seed -> results/<run_id>/
uv run aas sim run configs/sim_burst.yaml
```

The simulator (`sim/engine.py`) is a fluid model with 0.1 s ticks: FIFO cohorts per
partition, Kafka RangeAssignor partition assignment, startup delay, and eager
(stop-the-world) rebalances on every membership change. Its docstring states every
modelling assumption. With range assignment and uniform keys, the group's capacity is
`c·P/⌈P/N⌉`. For P = 12 that means N = 7…11 give no more capacity than N = 6.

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

## Running the testbed (Mode B)

Run all testbed commands **inside the Docker VM**, next to the broker. Run from Windows,
traffic crosses Docker Desktop's port forwarder, which stalls for 1–3 s whenever the host is
busy (see PREREGISTRATION D4).

```bash
docker compose up -d kafka
docker compose --profile testbed build testbed          # once, or after dependency changes
docker compose run --rm testbed aas calibrate           # writes calibration/results.json
docker compose run --rm --service-ports testbed aas testbed run configs/tb_burst.yaml
```

The repository is mounted at `/app`, so results land in `results/` as usual. Close heavy
desktop applications during runs. The VM load average is logged per second (`loadavg_1m`).

## Live dashboard (optional)

```bash
docker compose --profile monitoring up -d   # Kafka + Prometheus + Grafana
docker compose run --rm --service-ports testbed aas testbed run configs/tb_burst.yaml
```

Open <http://localhost:3000>. The *Kafka autoscaling testbed (SYNTHETIC load)* dashboard
opens by default (anonymous local access, no login). During a testbed run, `testbed/exporter.py`
serves the same per-second values written to `timeseries.parquet` on port 8000, and Prometheus
scrapes them every second. Panels: input rate with the forecast interval, consumers
(joined/starting/target vs P), lag, p50/p95/p99 latency against the SLO, SLO-violation
seconds, and consumer CPU/memory. Filter by run and policy at the top. To change panels,
edit `scripts/build_grafana_dashboard.py` and rerun it. The dashboard is for watching runs;
reported numbers always come from the files in `results/`.
