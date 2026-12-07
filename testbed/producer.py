"""Trace-replay producer (``python -m testbed.producer ...``).

Two modes:

* ``--trace CSV --t0 T``: replays the per-second rate trace from wall time ``T``. Pacing
  follows the cumulative target count ``∫ rate dt``, checked roughly every millisecond,
  so it behaves like a token bucket without drift. Messages go round-robin over
  partitions (uniform keys). Each second's send count is reported to the collector.
* ``--prefill N``: sends N messages as fast as possible, then exits (for calibration).

The message value carries the produce wall-clock timestamp (see ``testbed.common.MSG``).
"""

from __future__ import annotations

import argparse
import time

import numpy as np
from confluent_kafka import Producer

from testbed.common import MSG, send, udp_sender


def _producer(bootstrap: str) -> Producer:
    return Producer({
        "bootstrap.servers": bootstrap,
        "linger.ms": 5,
        "batch.num.messages": 10000,
        "queue.buffering.max.messages": 2_000_000,
        "acks": 1,
    })


def _produce(p: Producer, topic: str, part: int, value: bytes) -> None:
    while True:
        try:
            p.produce(topic, value=value, partition=part)
            return
        except BufferError:
            p.poll(0.005)


def main(argv: list[str] | None = None) -> None:
    """Replay a trace or prefill a topic."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", required=True)
    ap.add_argument("--topic", required=True)
    ap.add_argument("--partitions", type=int, required=True)
    ap.add_argument("--trace")
    ap.add_argument("--t0", type=float)
    ap.add_argument("--port", type=int, default=0)
    ap.add_argument("--prefill", type=int, default=0)
    a = ap.parse_args(argv)
    p = _producer(a.bootstrap)
    seq = 0

    if a.prefill:
        for seq in range(a.prefill):
            _produce(p, a.topic, seq % a.partitions, MSG.pack(time.time(), seq))
            if seq % 5000 == 0:
                p.poll(0)
        p.flush(60)
        return

    rates = np.loadtxt(a.trace, delimiter=",", skiprows=1, usecols=1, ndmin=1)
    cum = np.concatenate([[0.0], np.cumsum(rates)])
    T = len(rates)  # noqa: N806
    sock = udp_sender()
    sent_in_sec, cur_sec = 0, 0
    while time.time() < a.t0:
        time.sleep(0.001)
    while True:
        el = time.time() - a.t0
        s = int(el)
        if s != cur_sec:
            send(sock, a.port, {"type": "p", "s": cur_sec, "n": sent_in_sec})
            sent_in_sec, cur_sec = 0, s
        if s >= T:
            break
        target = int(cum[s] + rates[s] * (el - s))
        while seq < target:
            _produce(p, a.topic, seq % a.partitions, MSG.pack(time.time(), seq))
            seq += 1
            sent_in_sec += 1
            if seq % 1000 == 0:
                p.poll(0)
        p.poll(0)
        time.sleep(0.001)
    p.flush(30)
    send(sock, a.port, {"type": "pdone", "t": time.time(), "sent": seq})


if __name__ == "__main__":
    main()
