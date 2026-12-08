"""Shared testbed helpers: message format, latency histograms, simulated CPU work, UDP."""

from __future__ import annotations

import json
import math
import os
import socket
import struct
import time
from typing import Any

import numpy as np

# Containers on the compose network set AAS_BOOTSTRAP=kafka:19092 (see docker-compose.yml).
DEFAULT_BOOTSTRAP = os.environ.get("AAS_BOOTSTRAP", "localhost:9092")

MSG = struct.Struct("<dq")
"""Message value: produce wall-clock timestamp (s, float64) and sequence number."""

# Latency histogram: log10-spaced bins from 0.1 ms to 10^7 ms, 2% wide (~4.7% relative).
LOG_MIN, BIN_W, NBINS = -1.0, 0.02, 400


def lat_bin(ms: float) -> int:
    """Histogram bin index for a latency in milliseconds."""
    if ms <= 0:
        return 0
    return int(min(NBINS - 1, max(0.0, (math.log10(ms) - LOG_MIN) / BIN_W)))


def bin_upper_ms(i: np.ndarray | int) -> np.ndarray | float:
    """Upper edge of bin ``i`` in milliseconds (conservative value used for quantiles)."""
    return 10 ** (LOG_MIN + (np.asarray(i) + 1) * BIN_W)


def bin_center_ms(i: np.ndarray | int) -> np.ndarray | float:
    """Geometric centre of bin ``i`` in milliseconds."""
    return 10 ** (LOG_MIN + (np.asarray(i) + 0.5) * BIN_W)


def hist_quantile(counts: np.ndarray, q: float) -> float:
    """Quantile (upper bin edge) of a latency histogram; NaN if empty."""
    total = counts.sum()
    if total <= 0:
        return math.nan
    idx = int(np.searchsorted(np.cumsum(counts), q * total, side="left"))
    return float(bin_upper_ms(min(idx, NBINS - 1)))


def burn(iterations: int) -> int:
    """Simulated per-event CPU work: a fixed number of interpreter loop iterations."""
    x = 0
    for i in range(iterations):
        x += i
    return x


def calibrate_work_iterations(target_ms: float, trials: int = 7) -> int:
    """Iterations of :func:`burn` that take ``target_ms`` on this (idle) machine (median)."""
    probe = 200_000
    rates = []
    for _ in range(trials):
        t = time.perf_counter()
        burn(probe)
        rates.append(probe / (time.perf_counter() - t))
    return max(1, int(sorted(rates)[len(rates) // 2] * target_ms / 1000.0))


def udp_sender() -> socket.socket:
    """A UDP socket for sending metrics datagrams."""
    return socket.socket(socket.AF_INET, socket.SOCK_DGRAM)


def send(sock: socket.socket, port: int, obj: dict[str, Any]) -> None:
    """Send one JSON datagram to the collector on localhost."""
    sock.sendto(json.dumps(obj, separators=(",", ":")).encode(), ("127.0.0.1", port))
