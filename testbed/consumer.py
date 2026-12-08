"""One testbed consumer process (``python -m testbed.consumer ...``).

It joins the consumer group and, for every message, applies the processing cost and
then records end-to-end latency ``completion − produce_timestamp`` in a per-wall-second
histogram.

**Cost modes.** ``sleep`` (default, I/O-like): each event advances a virtual
``busy_until`` clock by ``cost_ms``, and the process sleeps whenever that clock is more
than 4 ms ahead of wall time. Throughput is therefore capped at ``1000 / cost_ms`` eps
per consumer, the event's completion time is ``busy_until``, and the coarse sleep
resolution on Windows does not distort it. ``cpu``: runs ``burn(iters)`` per event and
completes at wall time (CPU-bound; see PREREGISTRATION D3 for why it is not the default).

Each finished second is sent to the collector over UDP. Assignment and revocation
callbacks are reported as events.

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
    ap.add_argument("--cost-mode", choices=["sleep", "cpu"], default="sleep")
    ap.add_argument("--cost-ms", type=float, default=1.0)
    ap.add_argument("--iters", type=int, default=0, help="burn() iterations (cpu mode)")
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
    sleep_mode, cost_s, busy_until = a.cost_mode == "sleep", a.cost_ms / 1000.0, 0.0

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
            if sleep_mode:
                busy_until = max(busy_until, time.time()) + cost_s
                ahead = busy_until - time.time()
                if ahead > 0.004:
                    time.sleep(ahead)
                done_at = busy_until
            else:
                burn(a.iters)
                done_at = time.time()
            sec = int(done_at)
            if sec != cur:
                flush(cur)
                cur = sec
            produced, _ = MSG.unpack(m.value())
            hist[lat_bin((done_at - produced) * 1000.0)] += 1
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
