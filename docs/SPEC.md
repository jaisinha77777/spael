# Build Spec: Uncertainty-Aware Predictive Autoscaling for Kafka Stream Processing

(Original build prompt, kept for reference. Decisions made with the user are recorded in
`CLAUDE.md` and `eval/PREREGISTRATION.md`.)

## 0. Role and ground rules

Research prototype for a B.E. (CSE – Data Science) project at RV College of Engineering.

**Can a Kafka stream-processing system add consumer capacity before a burst arrives, so latency never starts to rise, without wasting resources?**

1. **Never fabricate results.** Every number in a README, plot, table or report must come from a run that was actually executed and logged. If a run was not done, write `TODO: not yet measured`.
2. **Synthetic data must be labelled.** All workloads are synthetic traces, and every plot title or caption says so.
3. **Reproducibility first.** Every experiment is driven by a YAML config and a seed, and writes its config, git commit hash and raw metrics next to its results.
4. **Make novelty claims carefully.** Predictive autoscaling is prior art (Daedalus 2024, PASCAL 2019, MMP-SPS 2026). Our contribution is the specific controller: an **uncertainty interval**, a **scaling-delay lead time**, the **Kafka partition cap**, and a **joint SLO/resource/overhead objective**. Do not claim more than that.
5. Work in phases (Section 9). At the end of each phase, run the tests and give a short summary before starting the next phase.
6. Prefer simple, readable code over clever code. Type hints everywhere, docstrings on public functions, and `ruff` + `pytest` must pass.

## 1. System overview

```
Workload generator ──► Kafka topic (P partitions)
                              │
                              ▼
                     Consumer group (N consumers, 1 ≤ N ≤ P)
                              │  per-event processing cost (simulated CPU work)
                              ▼
                     Sink (records end-to-end latency per event)

Metrics collector  ◄── lag, input rate, latency, CPU/mem, active consumers
        │
        ▼
Predictor (rate forecast + uncertainty interval)
        │
        ▼
Controller (SLO risk + scaling delay + partition cap + hysteresis + cost)
        │
        ▼
Scaler (starts/stops consumer processes → consumer-group rebalance)
```

Pipeline: **Kafka input → Metrics → Predictor → Controller → Consumers → Evaluation/Feedback.**

## 2. Two execution modes (build both)

### Mode A: discrete-event simulator (`sim/`)
- A fast, deterministic simulation of a Kafka-like partitioned queue, consumers with service rate `c` events/sec each, startup delay, and rebalance pause (all partitions stall for `rebalance_ms` whenever N changes).
- Used for **large sweeps**: many seeds × traces × parameter grids, in minutes.
- Must use **exactly the same** `Predictor` and `Controller` classes as Mode B, through a shared interface.

### Mode B: real Kafka testbed (`testbed/`)
- Docker Compose with **Apache Kafka in KRaft mode** (no ZooKeeper), plus Prometheus and Grafana (optional but nice to have).
- The producer replays a trace file at the target event rate (token-bucket pacing, multiple producer processes if one cannot reach 20k+ eps).
- Each consumer is a Python process using `confluent-kafka` in one consumer group. It simulates processing cost with a calibrated busy-loop or sleep, and emits latency = `consume_time − event.produce_timestamp`.
- The scaler starts and stops consumer processes (subprocess or `docker compose up --scale`). Measure the **actual** startup and rebalance delay, and log it.
- Used for **validation**: fewer runs, real behaviour. Report it separately from the simulator results.

Shared interface: `core/interfaces.py` (`Observation`, `Forecast`, `Predictor`, `Policy`).

## 3. Workload generator (`workloads/`)

Generate per-second rate traces (CSV: `t, rate`) for:
- `stable`: constant base rate with noise
- `ramp`: linear ramp from base to peak over a configurable duration
- `burst`: sudden step to peak, hold, then drop
- `periodic`: sinusoidal or diurnal pattern
- `multi_burst`: several bursts with random spacing (Poisson onsets)

Parameters to vary: base rate, peak rate, burst duration, rise time, noise level, and a **"precursor" signal option**, where a burst is preceded by a small ramp so forecasting is possible. Document clearly that a pure step with no precursor cannot be predicted by any forecaster.

Every trace is seeded and saved, and plotted with a "SYNTHETIC" label.

## 4. Predictors (`predictors/`)

Each returns a point forecast **and** an interval for horizon `H` = scaling lead time:
1. `LastValue` (naive)
2. `EWMA`
3. `HoltLinear` (double exponential smoothing; captures ramps)
4. `LinearAR`: ridge regression on the last k lags
5. (optional) `GBMQuantile`: LightGBM with quantile loss

**Uncertainty:** wrap any point predictor with **split/online conformal prediction** on recent residuals to get `[lower, upper]` at coverage `1−δ`. Log empirical coverage to check calibration.

Predictor evaluation script: MAE, MAPE, interval coverage and interval width per trace type.

## 5. Policies / controllers (`policies/`)

All policies output target parallelism `N_target`, clipped to `[N_min, P]`.

1. **Static**: fixed N (base-sized and peak-sized).
2. **Reactive**: scale up when lag > L_hi or p95 latency > SLO·θ, scale down when utilisation < u_lo for a sustained window, with a cooldown (HPA/KEDA-style baseline).
3. **Predictive (point)**: `N = ceil(λ̂(t+H) / c)` using the point forecast only.
4. **Proposed (uncertainty- and delay-aware)**:
   - Lead time `H = startup_delay + rebalance_delay + decision_interval` (measured, not guessed).
   - Conservative target rate: `λ_target = upper quantile of the forecast at t+H` (or a risk-weighted blend).
   - Capacity: `N_required = ceil(λ_target / c)`, `c` calibrated, plus backlog-drain term `ceil(lag / (c · drain_window))`.
   - Feasibility: `N_target = min(P, max(N_min, N_required))`. If `N_required > P`, log `PARTITION_CAP_HIT`.
   - **Cost-based action selection** over candidate N in a small neighbourhood:
     `J(N) = α · E[SLO violation penalty | N] + β · resource(N) + γ · scaling_overhead(ΔN)`,
     SLO risk estimated from the forecast distribution vs capacity `N·c`.
   - **Hysteresis**: scale down only after K consecutive low-risk decisions, and never while lag > 0.
5. **Ablations** (one switch each): no uncertainty, no lead time, no partition-cap awareness, no hysteresis, no cost objective.

α, β, γ, δ, K and the thresholds all live in config. Policy code is pure and unit-testable (no Kafka imports).

## 6. Capacity calibration (`calibration/`)

Before any experiment, in Mode B:
- For N = 1…P, drive increasing rates until p95 latency exceeds the SLO or lag grows without bound, and record sustainable throughput.
- Fit `c`, and check linearity and the partition-skew effect.
- Measure startup delay and rebalance delay distribution (mean, p95).
- Save to `calibration/results.json`. The simulator and controller read these values from there.

The deck's 4,000 eps/consumer and 8 partitions are illustrative only.

## 7. Metrics and evaluation (`eval/`)

Per run, 1 s time series to Parquet, and compute: latency mean/P50/P95/P99; throughput; lag (max, AUC); backlog recovery time after each burst; SLO violation rate and total violation duration; consumer-seconds, CPU and memory (testbed); scaling actions; total rebalance pause; partition-cap hits; forecast error; interval coverage.

Grid: trace type × peak rate × prediction-noise level × partitions × scaling delay × policy.
≥ 30 seeds per cell (sim), ≥ 5 runs per cell (testbed). Mean ± 95% bootstrap CI; paired Wilcoxon signed-rank over seeds with effect sizes. SLO, metrics and tests are fixed in `eval/PREREGISTRATION.md` before running.

## 8. Repository layout

See README. CLI entry points (Typer):
- `aas trace gen --type burst --seed 1`
- `aas calibrate`
- `aas sim run configs/sim_burst.yaml`
- `aas sim sweep configs/sweep_main.yaml --workers 8`
- `aas testbed run configs/tb_burst.yaml`
- `aas report build results/<sweep_id>`

## 9. Phased plan with acceptance criteria

**Phase 1: Skeleton and preregistration.** Scaffold, pyproject, ruff, pytest, CI. `PREREGISTRATION.md`. ✅ `pytest` passes, and `aas --help` works.

**Phase 2: Workloads + predictors.** All 5 trace types, plotted. All predictors, plus the conformal wrapper. ✅ Generators deterministic per seed; conformal coverage on a stationary series within ±3% of target.

**Phase 3: Simulator.** Partitioned queue, consumers, startup and rebalance delays, latency accounting. ✅ rate < N·c gives bounded lag; rate > N·c gives linear lag growth; rate > P·c gives lag growth even at N = P; a rebalance pauses consumption for the configured time.

**Phase 4: Policies + ablations.** Pure functions with unit tests per rule (cap, hysteresis, lead time, cost minimisation). ✅ Single-seed burst figure: rate, N(t), lag and p95 for all policies.

**Phase 5: Kafka testbed + calibration.** Docker Compose, producer, consumer, scaler, metrics collector. Run calibration. ✅ End-to-end burst run on real Kafka completes, and the measured rebalance delay is logged.

**Phase 6: Experiments.** Full simulator sweep (multiprocessing), then a smaller testbed set. ✅ Raw results per run id with config and git hash.

**Phase 7: Analysis and report.** `make_figures.py`: latency CDFs, violation-duration bars with CIs, resource-vs-violation Pareto, ablation table, forecast coverage, sensitivity over scaling delay and prediction noise, measured capacity-vs-rate chart. `reports/RESULTS.md` auto-generated with no hand-typed numbers. ✅ Every figure traces to a results folder.

## 10. Deliverables

1. Working repo with a README covering setup, quickstart, reproduction of every figure, and limitations.
2. Calibrated capacity and delay numbers.
3. Simulator sweep and testbed validation results, reported separately.
4. Ablation table.
5. Limitations: synthetic traces, single-node Kafka, linear capacity assumption, partition skew, unpredictability of bursts without a precursor.

## 11. Out of scope by default
Kubernetes/KEDA variant; real public traces.
