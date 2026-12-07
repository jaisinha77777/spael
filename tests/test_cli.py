from typer.testing import CliRunner

from core.cli import app

runner = CliRunner()


def test_help():
    result = runner.invoke(app, ["--help"])
    assert result.exit_code == 0
    for cmd in ("trace", "calibrate", "sim", "testbed", "report"):
        assert cmd in result.output


def test_unimplemented_command_fails_loudly():
    result = runner.invoke(app, ["sim", "run", "configs/base.yaml"])
    assert result.exit_code == 2
