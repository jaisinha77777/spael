# CLAUDE.md

Research prototype for a B.E. (CSE – Data Science) project at RVCE: uncertainty-aware
predictive autoscaling for Kafka consumer groups. The full build spec is in
`docs/SPEC.md`. Read it before starting a new phase.

## Non-negotiable rules
1. **Never fabricate results.** Every number in a README, plot, table or report comes from
   a logged run. If something was not measured, write `TODO: not yet measured`.
2. All workloads are **synthetic**, and every plot title or caption says so.
3. Every experiment is driven by a YAML config and a seed, and writes `config.yaml`,
   `meta.json` (git hash) and raw metrics into `results/<run_id>/` (see `core/config.py`).
4. Novelty claims are limited to the combination of uncertainty interval, scaling-delay
   lead time, partition cap and joint cost objective. Predictive autoscaling itself is prior art.
5. Work in phases (spec §9). At the end of each phase, run `uv run ruff check .` and
   `uv run pytest`, then show the user a summary before starting the next phase.
6. Simple, readable code. Type hints everywhere, docstrings on public functions.
   Policies and predictors are pure, with no Kafka imports.

## Decisions fixed with the user (2026-12-07)
- SLO: p95 end-to-end latency ≤ **500 ms** (1 s windows). Frozen in `eval/PREREGISTRATION.md`.
- Per-event processing cost: **~1 ms CPU busy-loop**, so c ≈ 1,000 eps (to be calibrated).
- Main partitions **P = 12**. Machine: 12 logical cores, 16 GB RAM, Windows 11 + Docker Desktop.
- Burst peaks are set relative to the calibrated `C_max = P·c` (0.6, 0.9 and 1.3×).
- Kubernetes/KEDA and real public traces are out of scope.

## Commands
- `uv sync` installs dependencies (Python 3.12; extras: `--extra testbed`, `--extra gbm`)
- `uv run pytest`, `uv run ruff check .`, `uv run aas --help`

## Preregistration
Do not edit the body of `eval/PREREGISTRATION.md`. Record changes in its Deviations log.
