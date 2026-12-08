"""Kafka-free tests of testbed helpers (histograms, delay extraction, calibration overlay)."""

import json

import numpy as np
import pytest

from core.config import REPO_ROOT, apply_calibration, load_config
from testbed.common import MSG, NBINS, bin_upper_ms, burn, hist_quantile, lat_bin
from testbed.infra import rebalance_episodes


def test_latency_histogram_roundtrip():
    for ms in (0.5, 1.0, 37.0, 480.0, 520.0, 12_000.0):
        b = lat_bin(ms)
        assert bin_upper_ms(b - 1) <= ms * 1.0001 and ms <= bin_upper_ms(b) * 1.0001
    assert lat_bin(0) == 0 and lat_bin(1e12) == NBINS - 1
    h = np.zeros(NBINS)
    for ms, n in ((10.0, 90), (1000.0, 10)):
        h[lat_bin(ms)] += n
    assert hist_quantile(h, 0.5) == pytest.approx(10.0, rel=0.05)
    assert hist_quantile(h, 0.95) == pytest.approx(1000.0, rel=0.05)
    assert np.isnan(hist_quantile(np.zeros(NBINS), 0.5))


def test_message_format_and_burn():
    ts, seq = MSG.unpack(MSG.pack(1234.5, 7))
    assert (ts, seq) == (1234.5, 7) and MSG.size == 16
    assert burn(10) == 45


def test_rebalance_episodes_join_and_leave():
    ev = [
        {"cid": 0, "ev": "assigned", "t": 0.0},
        {"cid": 1, "ev": "assigned", "t": 0.1},
        # cid 2 joins: 0 and 1 revoke, then all three assigned
        {"cid": 0, "ev": "revoked", "t": 10.0},
        {"cid": 1, "ev": "revoked", "t": 10.2},
        {"cid": 2, "ev": "assigned", "t": 12.5},
        {"cid": 0, "ev": "assigned", "t": 12.6},
        {"cid": 1, "ev": "assigned", "t": 12.7},
        # cid 2 leaves: it revokes and stops, the others revoke and get re-assigned
        {"cid": 2, "ev": "revoked", "t": 30.0},
        {"cid": 0, "ev": "revoked", "t": 30.1},
        {"cid": 1, "ev": "revoked", "t": 30.1},
        {"cid": 2, "ev": "stopped", "t": 30.2},
        {"cid": 0, "ev": "assigned", "t": 31.0},
        {"cid": 1, "ev": "assigned", "t": 31.5},
    ]
    eps = rebalance_episodes(ev)
    assert [round(e["duration"], 3) for e in eps] == [2.7, 1.5]


def test_apply_calibration(tmp_path):
    cfg = load_config(REPO_ROOT / "configs" / "base.yaml")
    missing = apply_calibration(cfg, path=tmp_path / "none.json")
    assert missing["calibration"]["applied"] is False
    assert missing["consumer"]["capacity_eps"] == cfg["consumer"]["capacity_eps"]
    with pytest.raises(FileNotFoundError):
        apply_calibration(cfg, require=True, path=tmp_path / "none.json")
    cal = {"capacity": {"c_eps": 812.0}, "startup": {"ready_s_mean": 1.2},
           "rebalance": {"duration_s_mean": 2.4}, "base_latency_ms": {"value": 9.0},
           "work": {"iterations_per_event": 8000}, "git_commit": "abc"}
    f = REPO_ROOT / "calibration" / f"_test_{tmp_path.name}.json"
    f.write_text(json.dumps(cal))
    try:
        out = apply_calibration(cfg, path=f)
    finally:
        f.unlink()
    assert out["consumer"]["capacity_eps"] == 812.0
    assert out["consumer"]["rebalance_delay_s"] == 2.4
    assert out["consumer"]["work_iterations"] == 8000
    assert out["calibration"]["applied"] is True
    assert cfg["consumer"]["capacity_eps"] == 1000  # input not mutated


def test_exporter_publishes_logged_row():
    import socket
    import urllib.request

    from testbed.exporter import Exporter

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    ex = Exporter(port, run="r1", policy="proposed", partitions=12, slo_ms=500)
    assert ex.enabled
    ex.publish({"input_rate": 1234.0, "lag": 7, "p95_ms": float("nan"), "active": 3})
    body = urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=5).read().decode()
    assert 'aas_input_rate{policy="proposed",run="r1"} 1234.0' in body
    assert 'aas_partitions{policy="proposed",run="r1"} 12.0' in body
    assert 'aas_p95_ms{policy="proposed",run="r1"}' not in body  # NaN skipped, never set
