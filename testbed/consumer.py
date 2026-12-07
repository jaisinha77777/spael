"""One testbed consumer process (``python -m testbed.consumer ...``).

It joins the consumer group and, for every message, runs the calibrated CPU work and
then records end-to-end latency ``now − produce_timestamp`` in a per-wall-second
histogram. Each finished second is sent to the collector over UDP. Assignment and
revocation callbacks are reported as events.

**Graceful stop:** closing the process's stdin (EOF) makes it call ``close()``, which
leaves the group immediately and triggers a rebalance, as a real scale-down does.
"""

from __future__ import annotations

import argparse
import sys
import threading
import time
from collections import defaultdict

from confluent_kafka import Consumer

from testbed.common import MSG, burn, lat_bin, send, udp_sender


def main(argv: list[str] | None = None) -> None:
    """Run the consumer until stdin closes."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--cid", type=int, required=True)
    ap.add_argument("--bootstrap", required=True)
    ap.add_argument("--topic", required=True)
    ap.add_argument("--group", required=True)
    ap.add_argument("--iters", type=int, required=True, help="burn() iterations per event")
    ap.add_argument("--port", type=int, required=True, help="collector UDP port")
    ap.add_argument("--batch", type=int, default=100)
    a = ap.parse_args(argv)

    sock = udp_sender()
    cid = a.cid
    stop = threading.Event()

    def watch_stdin() -> None:
        sys.stdin.read()  # returns at EOF
        stop.set()

    threading.Thread(target=watch_stdin, daemon=True).start()

    def on_assign(_c: Consumer, parts: list) -> None:
        send(sock, a.port, {"type": "ev", "cid": cid, "ev": "assigned", "t": time.time(),
                            "parts": [p.partition for p in parts]})

    def on_revoke(_c: Consumer, parts: list) -> None:
        send(sock, a.port, {"type": "ev", "cid": cid, "ev": "revoked", "t": time.time(),
                            "parts": [p.partition for p in parts]})

    c = Consumer({
        "bootstrap.servers": a.bootstrap,
        "group.id": a.group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
        "auto.commit.interval.ms": 200,
        "partition.assignment.strategy": "range",  # eager protocol, as in the simulator
        "session.timeout.ms": 10000,
        "heartbeat.interval.ms": 1000,
        "fetch.wait.max.ms": 20,
    })
    c.subscribe([a.topic], on_assign=on_assign, on_revoke=on_revoke)
    send(sock, a.port, {"type": "ev", "cid": cid, "ev": "ready", "t": time.time()})

    hist: dict[int, int] = defaultdict(int)
    count, cur = 0, int(time.time())

    def flush(sec: int) -> None:
        nonlocal count
        send(sock, a.port, {"type": "h", "cid": cid, "s": sec, "n": count,
                            "b": {str(k): v for k, v in hist.items()}})
        hist.clear()
        count = 0

    while not stop.is_set():
        msgs = c.consume(num_messages=a.batch, timeout=0.05)
        for m in msgs:
            if m.error():
                continue
            burn(a.iters)
            now = time.time()
            sec = int(now)
            if sec != cur:
                flush(cur)
                cur = sec
            produced, _ = MSG.unpack(m.value())
            hist[lat_bin((now - produced) * 1000.0)] += 1
            count += 1
        now_sec = int(time.time())
        if now_sec != cur:
            flush(cur)
            cur = now_sec
    flush(cur)
    c.close()
    send(sock, a.port, {"type": "ev", "cid": cid, "ev": "stopped", "t": time.time()})


if __name__ == "__main__":
    main()
