import datetime as dt
import json

import yaml

from core.config import REPO_ROOT, deep_merge, load_config, make_run_id, write_run_metadata


def test_deep_merge_does_not_mutate():
    base = {"a": {"b": 1, "c": 2}, "d": 3}
    out = deep_merge(base, {"a": {"b": 9}})
    assert out == {"a": {"b": 9, "c": 2}, "d": 3}
    assert base["a"]["b"] == 1


def test_extends(tmp_path):
    (tmp_path / "base.yaml").write_text(yaml.safe_dump({"x": {"y": 1, "z": 2}}))
    (tmp_path / "child.yaml").write_text("extends: base.yaml\nx:\n  y: 5\n")
    assert load_config(tmp_path / "child.yaml") == {"x": {"y": 5, "z": 2}}


def test_base_config_matches_preregistration():
    cfg = load_config(REPO_ROOT / "configs" / "base.yaml")
    assert cfg["slo"]["p95_latency_ms"] == 500
    assert cfg["kafka"]["partitions"] == 12


def test_run_metadata(tmp_path):
    meta_path = write_run_metadata(tmp_path / "run", {"k": 1}, seed=7, mode="sim")
    meta = json.loads(meta_path.read_text())
    assert meta["seed"] == 7 and meta["mode"] == "sim"
    assert "git_commit" in meta
    assert yaml.safe_load((tmp_path / "run" / "config.yaml").read_text()) == {"k": 1}


def test_run_id_format():
    rid = make_run_id("burst", 3, now=dt.datetime(2026, 1, 2, 3, 4, 5, tzinfo=dt.UTC))
    assert rid == "20260102T030405Z_burst_s3"
