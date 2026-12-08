# Preregistration

**Status:** frozen at the end of Phase 1 (2026-12-07), before any experiment was run.
Changes after this point go in the *Deviations log* at the bottom, with date and reason.
The original text above the log is not edited.

## 1. Research question

Can a Kafka consumer group add capacity **before** a burst arrives, so that end-to-end
latency does not rise, without spending more consumer-seconds than needed?

**Claimed contribution (scope-limited).** Predictive autoscaling for stream processing
is prior art (e.g. PASCAL 2019, Daedalus 2024, MMP-SPS 2026). We evaluate one specific
controller that combines:
(a) a conformal **uncertainty interval** on the rate forecast,
(b) a **lead time** equal to the measured scaling delay,
(c) awareness of the **Kafka partition cap** (N ≤ P), and
(d) a **joint SLO / resource / scaling-overhead cost** for choosing N.
We claim nothing beyond the measured effect of this combination and its ablations.

## 2. Fixed definitions

| Item | Definition |
|---|---|
| End-to-end latency | `consume_complete_time − event.produce_timestamp`, per event, in ms. |
| SLO | **p95 end-to-end latency ≤ 500 ms**, evaluated in 1-second windows. |
| Window p95 | p95 latency of the events whose processing *completed* in that 1 s window. |
| SLO-violating second | A 1 s window where window p95 > 500 ms, **or** where no event completed while lag > 0 (a stall, such as a rebalance pause, counts as a violation). |
| Evaluation window | From `t = warmup_s` (60 s) to the end of the trace, plus a drain tail that ends when lag first reaches 0 or 120 s after the trace ends, whichever comes first. Bounding the tail makes it identical across policies. |
| Per-event processing cost | ~1 ms CPU busy-loop (calibrated in Phase 5). |
| Partitions (main) | P = 12. The simulator sensitivity sweep also uses P ∈ {6, 24}. |
| Consumer capacity `c` | Sustainable eps per consumer measured by calibration (Phase 5). The value 4,000 eps/consumer from the deck is illustrative only and is not used. |
| Consumer-seconds | ∫ N(t) dt over the evaluation window, where N counts consumers that are started, including ones still starting up. |

### Burst sizing (relative to calibrated capacity)

Because `c` is not yet measured, peak rates are fixed **relative to the calibrated
maximum capacity** `C_max = P · c`:

- `peak = 0.6 · C_max`: feasible with headroom
- `peak = 0.9 · C_max`: feasible but tight
- `peak = 1.3 · C_max`: infeasible. Tests partition-cap behaviour. Every policy is expected
  to violate here; we report it separately and exclude it from H1 and H2.

Base rate = `0.1 · C_max`. With c ≈ 1,000 eps and P = 12, C_max ≈ 12,000 eps, so the deck's
20,000 eps burst would fall in the infeasible regime on this hardware.

## 3. Metrics

**Primary metric:** total SLO-violation duration (seconds) per run.

**Primary resource metric:** consumer-seconds per run.

**Secondary (descriptive, not tested):** mean, p50, p95 and p99 latency; max lag; area under
the lag curve; backlog recovery time after each burst; number of scaling actions; total
rebalance pause time; partition-cap hits; forecast MAE and MAPE; empirical interval coverage
and width; CPU and memory (testbed only).

## 4. Policies compared

1. `static_base`: N sized for the base rate
2. `static_peak`: N = min(P, ⌈peak / c⌉), over-provisioned
3. `reactive`: lag/latency thresholds with cooldown (HPA/KEDA-style)
4. `predictive_point`: ⌈λ̂(t+H) / c⌉ from the point forecast
5. `proposed`: uncertainty + lead time + cap + cost + hysteresis
6. Ablations of `proposed`: `−uncertainty`, `−lead_time`, `−cap`, `−hysteresis`, `−cost`

All policies use the same predictor family. The choice of predictor for `proposed` and
`predictive_point` is made on the **predictor-evaluation** traces (Phase 2, seeds 1000–1099),
which never overlap with the policy-comparison seeds (0–29 in the simulator, 100–104 on
the testbed).

## 5. Hypotheses (confirmatory)

Tested on the **feasible** cells (peak ∈ {0.6, 0.9}·C_max) of the burst-with-precursor,
ramp, periodic and multi-burst traces.

- **H1 (SLO):** `proposed` has lower SLO-violation duration than `reactive`.
- **H2 (resource):** `proposed` uses fewer consumer-seconds than `static_peak`.
- **H3 (feasibility invariant):** N(t) ≤ P at every tick, in every run of every
  cap-aware policy. This is checked deterministically. A single violation falsifies H3.
- **H4 (ablations):** for each ablation A, `proposed` is no worse than A on the primary
  metric. Tested in the same direction as H1. Ablations are expected to differ mainly on
  specific traces (e.g. `−lead_time` on fast bursts), so H4 is reported per trace type.

**Explicit non-hypothesis:** on a **pure step burst with no precursor**, no forecaster can
anticipate the onset. We report these cells but make no claim of predictive advantage there.

## 6. Statistical analysis

- **Unit of analysis:** one run (seed). Comparisons are **paired by seed**: within a cell,
  every policy sees the identical trace realisation.
- **Replication:** ≥ 30 seeds per cell in the simulator, ≥ 5 runs per cell on the testbed.
  Testbed results are reported separately from simulator results and are never pooled.
- **Test:** two-sided Wilcoxon signed-rank test on paired differences, α = 0.05.
- **Multiplicity:** Holm–Bonferroni within each hypothesis family (H1, H2 and H4
  separately) across cells.
- **Effect sizes:** matched-pairs rank-biserial correlation, and the Hodges–Lehmann
  median paired difference with a 95% bootstrap CI.
- **Summaries:** mean ± 95% percentile bootstrap CI (10,000 resamples, fixed bootstrap seed).
- **Testbed (n = 5):** the smallest achievable two-sided Wilcoxon p-value with n = 5 is
  0.0625, so testbed results are **descriptive validation only** (direction and magnitude
  compared with the simulator). Confirmatory claims rest on the simulator.

## 7. Success criteria (from the project deck)

The project is a success on a given trace type if all of the following hold:

1. H1 holds: significantly lower violation duration than `reactive`.
2. H2 holds: significantly fewer consumer-seconds than `static_peak`.
3. H3 holds: N ≤ P always.

We report negative or null outcomes in the same detail as positive ones. If `proposed`
fails a criterion on some trace type, the report says so for that trace type.

## 8. What is fixed vs. tuned

- **Fixed now:** the SLO, the metric definitions, the tests, the seeds, the hypotheses and
  the relative burst sizes.
- **Calibrated (Phase 5), not tuned:** c, startup delay, rebalance delay.
- **Tuned on a separate tuning set (seeds 2000–2009) before the main sweep:** controller
  weights α, β, γ, coverage 1−δ, hysteresis K, and the reactive thresholds. Each policy
  gets the same tuning budget (grid size), to avoid tuning only the proposed method.
  The selected values are frozen in a config committed before the main sweep runs.

## Deviations log

### D1 (2026-12-08): add burst rise time as a grid factor; add onset-window forecast metrics

*Made before any simulator or testbed policy run.*

**What changed.**
1. Burst **rise time** `rise_s ∈ {0, 15, 30, 60}` s (with no precursor) becomes a factor of
   the experiment grid, alongside the existing precursor variant (`precursor_s = 60`,
   `rise_s = 0`).
2. Onset-window forecast metrics are added as **secondary, descriptive** metrics:
   `onset_coverage`, `onset_upper_shortfall_pct` and `onset_point_shortfall_pct`
   (defined in `predictors/evaluate.py`).
3. The H1 and H4 cells are clarified: the confirmatory family covers all feasible cells
   **except** the pure step (`precursor_s = 0` and `rise_s = 0`). That cell stays an
   explicit non-hypothesis (section 5). Cells with `rise_s > 0` are included.

**Why.** A preliminary predictor evaluation (run `20261207T184035Z_predeval_s1000`,
placeholder 13 s horizon) showed that a 60 s precursor ramp reaching 15% of the jump does
not make the burst's *magnitude* forecastable. Forecast error on `burst_precursor` was
indistinguishable from `burst_step`. A burst becomes forecastable when its rise is slower
than the scaling lead time, so the rise time is the factor that determines whether
prediction can help. Without it, the grid could not separate the contribution of
forecasting from that of a wide upper bound. No policy results existed when this was decided.

### D2 (2026-12-08): partition awareness includes useful group sizes; SLO penalty definition

*Made after the Phase 3 simulator runs of static policies, and before any adaptive-policy run.*

**What changed.**
1. Contribution (c), "awareness of the Kafka partition cap", now means: N ≤ P, **and**
   N is chosen only from the sizes at which group capacity increases. Under uniform keys
   and any balanced assignor, N consumers on P partitions sustain `c·P/⌈P/N⌉`, so for P = 12
   only N ∈ {1, 2, 3, 4, 6, 12} are useful. The `−cap` ablation removes both (naive
   capacity N·c, no upper limit). H3 still applies to all cap-aware policies. The `−cap`
   ablation is expected to violate it and is excluded from H3.
2. The controller's SLO penalty is defined as `risk(N) + E[(D − cap(N))⁺]/c`: the violation
   probability plus the expected unmet demand in consumers. Probability alone ties when
   every candidate is overloaded, and the tie then picks the smallest N. This was found by
   a unit test, not by looking at results.

**Why.** (1) The Phase 3 simulator showed that N = 7–11 add cost but no capacity at P = 12. This
is a property of Kafka partition assignment, not of the controller, and the testbed (Phase 5)
must confirm it on real Kafka. The baselines are unchanged: `reactive` and `predictive_point`
keep the plain N ≤ P cap, as HPA/KEDA do. (2) This is a correctness fix to the controller
definition.


### D3 (2026-12-08): per-event processing cost becomes a 1 ms sleep (I/O-like), not a CPU busy-loop

*Decided by the project owner after the first testbed calibration, and before any testbed
policy run.*

**What changed.** Testbed consumers simulate the 1 ms per-event cost with a sleep (a virtual
"busy until" clock: 1 ms per event, sleeping whenever it runs ahead of wall time) instead of
a CPU busy-loop. The CPU mode remains available (`consumer.cost_mode: cpu`).

**Why.** The first calibration (run `20261207T205729Z_calibration_s0`, kept as
`calibration/results_cpu_busyloop_20261207.json`) showed that this host (Intel i5-13420H, a
hybrid 4 P-core + 4 E-core laptop CPU shared with the Docker VM) cannot sustain a CPU-bound
workload consistently. Per-consumer throughput fell from 527 eps (N = 2) to 134 eps
(N = 12), total throughput peaked at about 1.8k eps at N = 6, and the work-loop speed
varied 2.6x between an idle and a busy machine. With that much contention the testbed would
measure laptop thermals and core scheduling, not Kafka scaling behaviour. A sleep-based cost
keeps per-consumer capacity independent of host load, so the testbed validates what the
simulator models: rebalances, lag, partition assignment and delays. This narrows external
validity to I/O-bound processing, which is reported as a limitation.

The same first calibration also showed that draining a backlog in every partition cannot
reveal the range-assignment plateau, because every consumer stays busy. The useful-sizes
effect (D2) is therefore tested with steady, uniform input at stepped rates
(`calibration/calibrate.py`, step 2).

### D4 (2026-12-08): testbed processes run inside the Docker VM, not on the Windows host

*Made before any testbed policy run. No preregistered metric, hypothesis or threshold changes.*

**What changed.** Producer, consumers, controller and collector run in a Linux container
(`docker compose run testbed ...`, `Dockerfile.testbed`) on the same Docker network as the
broker (listener `kafka:19092`). Calibration starts with 60 s of unmeasured load to warm up
the broker. Every testbed timeseries records the VM's 1-minute load average (`loadavg_1m`).

**Why.** In the first sleep-cost calibration (run `20261208T075507Z_calibration_s0`, run
from Windows), p95 was about 1 s even at 80% load, while lag stayed small. Diagnostics showed
the delay was added before messages reached the broker. Producer delivery latency from
Windows at 3000 eps varied between runs from p50 8 ms / p95 101 ms to p50 958 ms /
p95 3.5 s, while Kafka's own producer benchmark inside the broker container gave p50 6 ms /
p95 34–59 ms at the same moment. The Windows→VM port forwarder and the Windows scheduler
(other desktop applications using 2+ cores) cause these stalls. They are artifacts of the
laptop setup, not Kafka behaviour, and they are invisible to lag. A cold broker (right after
a restart) showed the same symptom inside the VM, hence the warm-up. Host load can still
pause the whole VM; runs whose `loadavg_1m` is high are reported as such, never silently
dropped.
