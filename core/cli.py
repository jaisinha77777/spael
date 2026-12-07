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
    config: Path | None = typer.Option(None, help="Optional YAML with trace parameters."),
) -> None:
    """Generate a seeded synthetic rate trace (CSV: t, rate)."""
    _not_yet(2, "trace gen")


@app.command()
def calibrate(config: Path = typer.Option(Path("configs/calibration.yaml"))) -> None:
    """Measure per-consumer capacity and startup/rebalance delays on real Kafka."""
    _not_yet(5, "calibrate")


@sim_app.command("run")
def sim_run(config: Path) -> None:
    """Run one simulator experiment from a YAML config."""
    _not_yet(3, "sim run")


@sim_app.command("sweep")
def sim_sweep(config: Path, workers: int = typer.Option(8, help="Parallel processes.")) -> None:
    """Run a simulator parameter sweep."""
    _not_yet(6, "sim sweep")


@testbed_app.command("run")
def testbed_run(config: Path) -> None:
    """Run one experiment on the real Kafka testbed."""
    _not_yet(5, "testbed run")


@report_app.command("build")
def report_build(results_dir: Path) -> None:
    """Build figures and RESULTS.md from a results folder."""
    _not_yet(7, "report build")


if __name__ == "__main__":
    app()
