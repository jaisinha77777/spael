"""``aas`` command-line entry point.

Commands are wired up phase by phase. A command that is not yet implemented exits
with code 2 and says which phase will add it. It never prints placeholder results.
"""

from __future__ import annotations

from pathlib import Path

import typer

app = typer.Typer(
    help="Uncertainty-aware predictive autoscaling for Kafka (research prototype).",
    no_args_is_help=True,
)
trace_app = typer.Typer(help="Synthetic workload traces.", no_args_is_help=True)
sim_app = typer.Typer(help="Discrete-event simulator (Mode A).", no_args_is_help=True)
testbed_app = typer.Typer(help="Real Kafka testbed (Mode B).", no_args_is_help=True)
report_app = typer.Typer(help="Figures and reports from real results.", no_args_is_help=True)
app.add_typer(trace_app, name="trace")
app.add_typer(sim_app, name="sim")
app.add_typer(testbed_app, name="testbed")
app.add_typer(report_app, name="report")


def _not_yet(phase: int, what: str) -> None:
    typer.echo(f"'{what}' is not implemented yet (planned for Phase {phase}).", err=True)
    raise typer.Exit(code=2)


@trace_app.command("gen")
def trace_gen(
    type_: str = typer.Option(..., "--type", help="stable|ramp|burst|periodic|multi_burst"),
    seed: int = typer.Option(0, help="RNG seed."),
    config: Path = typer.Option(Path("configs/traces.yaml"), help="Trace parameter YAML."),
    precursor_s: int | None = typer.Option(
        None, help="Override precursor length (burst/multi_burst); 0 = pure step."
    ),
    out_dir: Path = typer.Option(Path("workloads/traces"), help="Output directory."),
) -> None:
    """Generate, save and plot a seeded SYNTHETIC rate trace (CSV: t, rate)."""
    from core.config import load_config
    from workloads.generators import (
        generate_trace,
        params_from_config,
        plot_trace,
        save_trace,
    )

    overrides = {} if precursor_s is None else {"precursor_s": precursor_s}
    params = params_from_config(load_config(config), type_, overrides)
    df = generate_trace(type_, params, seed)
    csv_path = save_trace(df, type_, params, seed, out_dir)
    png = plot_trace(df, f"{csv_path.stem} trace", csv_path.with_suffix(".png"))
    typer.echo(f"wrote {csv_path} and {png}")


predict_app = typer.Typer(help="Rate predictors.", no_args_is_help=True)
app.add_typer(predict_app, name="predict")


@predict_app.command("eval")
def predict_eval(
    config: Path = typer.Option(Path("configs/predictor_eval.yaml")),
    traces: Path = typer.Option(Path("configs/traces.yaml")),
    seeds: int | None = typer.Option(None, help="Override number of seeds."),
    workers: int = typer.Option(4, help="Parallel processes."),
    out_root: Path = typer.Option(Path("results")),
) -> None:
    """Evaluate predictors (MAE, MAPE, interval coverage and width) on SYNTHETIC traces."""
    from core.config import load_config
    from predictors.evaluate import run_evaluation

    cfg = load_config(config)
    if seeds is not None:
        cfg["seeds"]["count"] = seeds
    run_dir = run_evaluation(cfg, load_config(traces), out_root, workers=workers)
    typer.echo(f"wrote {run_dir}")


@app.command()
def calibrate(config: Path = typer.Option(Path("configs/calibration.yaml"))) -> None:
    """Measure per-consumer capacity and startup/rebalance delays on real Kafka."""
    from calibration.calibrate import run_calibration

    typer.echo(f"wrote {run_calibration(config)}")


@sim_app.command("run")
def sim_run(config: Path) -> None:
    """Run one simulator experiment (all policies in the config, one trace, one seed)."""
    from sim.runner import run_experiment

    typer.echo(f"wrote {run_experiment(config)}")


@sim_app.command("sweep")
def sim_sweep(config: Path, workers: int = typer.Option(8, help="Parallel processes.")) -> None:
    """Run a simulator parameter sweep."""
    _not_yet(6, "sim sweep")


@testbed_app.command("run")
def testbed_run(config: Path) -> None:
    """Run every policy in the config on the real Kafka testbed (one after another)."""
    from testbed.run import run_testbed

    typer.echo(f"wrote {run_testbed(config)}")


@report_app.command("build")
def report_build(results_dir: Path) -> None:
    """Build figures and RESULTS.md from a results folder."""
    _not_yet(7, "report build")


if __name__ == "__main__":
    app()
