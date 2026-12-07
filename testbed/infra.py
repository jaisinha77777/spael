"""Testbed infrastructure: metrics collector (UDP), lag reader, topic admin, consumer scaler."""

from __future__ import annotations

import json
import socket
import subprocess
import sys
import threading
import time
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO, Any

import numpy as np
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from core.config import REPO_ROOT
from testbed.common import NBINS

# ----------------------------------------------------------------------------- collector


class Collector:
    """Receives UDP datagrams from producer and consumers; aggregates per wall second."""

    def __init__(self) -> None:
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8 * 1024 * 1024)
        self.sock.bind(("127.0.0.1", 0))
        self.port: int = self.sock.getsockname()[1]
        self.lock = threading.Lock()
        self.hist: dict[int, np.ndarray] = {}
        self.done: dict[int, float] = defaultdict(float)
        self.per_consumer: dict[tuple[int, int], int] = defaultdict(int)
        self.produced: dict[int, int] = {}
        self.events: list[dict[str, Any]] = []
        self.producer_done = False
        self._run = True
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def _loop(self) -> None:
        self.sock.settimeout(0.2)
        while self._run:
            try:
                data, _ = self.sock.recvfrom(65535)
            except TimeoutError:
                continue
            except OSError:
                break
            msg = json.loads(data)
            with self.lock:
                kind = msg["type"]
                if kind == "h":
                    s = msg["s"]
                    h = self.hist.setdefault(s, np.zeros(NBINS))
                    for b, n in msg["b"].items():
                        h[int(b)] += n
                    self.done[s] += msg["n"]
                    self.per_consumer[(msg["cid"], s)] += msg["n"]
                elif kind == "p":
                    self.produced[msg["s"]] = msg["n"]
                elif kind == "pdone":
                    self.producer_done = True
                    self.events.append({"ev": "producer_done", **msg})
                elif kind == "ev":
                    self.events.append(msg)

    def second(self, wall_sec: int) -> tuple[np.ndarray, float]:
        """Merged latency histogram and completed count for one wall-clock second."""
        with self.lock:
            return self.hist.get(wall_sec, np.zeros(NBINS)).copy(), self.done.get(wall_sec, 0.0)

    def events_snapshot(self) -> list[dict[str, Any]]:
        """Copy of all consumer/producer events received so far."""
        with self.lock:
            return list(self.events)

    def close(self) -> None:
        """Stop the receiver thread and close the socket."""
        self._run = False
        self._thread.join(timeout=2)
        self.sock.close()


# ----------------------------------------------------------------------------- kafka admin


def create_topic(bootstrap: str, topic: str, partitions: int) -> None:
    """Create ``topic`` with ``partitions`` partitions (RF 1) and wait until it exists."""
    admin = AdminClient({"bootstrap.servers": bootstrap})
    fut = admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])
    fut[topic].result(timeout=30)
    for _ in range(100):
        md = admin.list_topics(topic, timeout=10)
        t = md.topics.get(topic)
        if t is not None and t.error is None and len(t.partitions) == partitions:
            return
        time.sleep(0.1)
    raise RuntimeError(f"topic {topic} did not appear")


def delete_topics(bootstrap: str, prefix: str) -> list[str]:
    """Delete all topics whose name starts with ``prefix``; return their names."""
    admin = AdminClient({"bootstrap.servers": bootstrap})
    names = [t for t in admin.list_topics(timeout=10).topics if t.startswith(prefix)]
    if names:
        for f in admin.delete_topics(names).values():
            f.result(timeout=30)
    return names


class LagReader:
    """Total consumer-group lag: sum over partitions of high watermark − committed offset."""

    def __init__(self, bootstrap: str, topic: str, group: str, partitions: int) -> None:
        self.c = Consumer({"bootstrap.servers": bootstrap, "group.id": group,
                           "enable.auto.commit": False})
        self.tps = [TopicPartition(topic, p) for p in range(partitions)]

    def lag(self) -> int:
        """Current lag in events (uncommitted partitions count from the low watermark)."""
        total = 0
        committed = self.c.committed(self.tps, timeout=10)
        for tp in committed:
            lo, hi = self.c.get_watermark_offsets(
                TopicPartition(tp.topic, tp.partition), timeout=10, cached=False)
            off = tp.offset if tp.offset >= 0 else lo
            total += max(0, hi - off)
        return total

    def close(self) -> None:
        """Close the admin consumer."""
        self.c.close()


# ----------------------------------------------------------------------------- scaler


@dataclass
class Handle:
    """One consumer process."""

    cid: int
    proc: subprocess.Popen
    spawned: float
    log: IO[bytes]
    stopping: float | None = None
    assigned: bool = False
    parts: list[int] = field(default_factory=list)


class Scaler:
    """Starts and stops consumer processes to reach a target group size.

    It follows the simulator's semantics: a scale-up spawns processes (each joins the
    group when ready), and a scale-down stops starting processes first, then the newest
    active ones, by closing their stdin, which gives a graceful ``close()``.
    """

    def __init__(self, consumer_args: list[str], log_dir: Path) -> None:
        self.consumer_args = consumer_args
        self.log_dir = log_dir
        self.handles: list[Handle] = []
        self.next_cid = 0
        self.actions: list[dict[str, Any]] = []
        self.target = 0

    def live(self) -> list[Handle]:
        """Processes not yet asked to stop."""
        return [h for h in self.handles if h.stopping is None]

    def update_from_events(self, events: list[dict[str, Any]]) -> None:
        """Track which consumers currently hold an assignment."""
        by = {h.cid: h for h in self.handles}
        for e in events:
            h = by.get(e.get("cid", -1))
            if h is None:
                continue
            if e["ev"] == "assigned":
                h.assigned, h.parts = True, e["parts"]
            elif e["ev"] == "revoked":
                h.parts = []

    def counts(self) -> tuple[int, int]:
        """(members that have joined, processes still starting) among live consumers."""
        live = self.live()
        joined = sum(h.assigned for h in live)
        return joined, len(live) - joined

    def spawn(self, n: int) -> None:
        """Start ``n`` consumer processes."""
        for _ in range(n):
            cid = self.next_cid
            self.next_cid += 1
            log = (self.log_dir / f"consumer_{cid}.log").open("wb")
            proc = subprocess.Popen(
                [sys.executable, "-m", "testbed.consumer", "--cid", str(cid),
                 *self.consumer_args],
                stdin=subprocess.PIPE, stdout=log, stderr=subprocess.STDOUT, cwd=REPO_ROOT,
            )
            self.handles.append(Handle(cid, proc, time.time(), log))

    def stop(self, n: int) -> None:
        """Gracefully stop ``n`` consumers: unjoined first, then the newest members."""
        live = self.live()
        order = [h for h in reversed(live) if not h.assigned] + [
            h for h in reversed(live) if h.assigned]
        for h in order[:n]:
            h.stopping = time.time()
            try:
                assert h.proc.stdin is not None
                h.proc.stdin.close()
            except OSError:
                pass

    def apply(self, target: int, now_rel: float) -> None:
        """Move the group toward ``target`` consumers."""
        target = max(0, int(target))
        current = len(self.live())
        self.target = target
        if target > current:
            self.spawn(target - current)
            self.actions.append({"t": now_rel, "kind": "scale_up", "from": current, "to": target})
        elif target < current:
            self.stop(current - target)
            self.actions.append({"t": now_rel, "kind": "scale_down", "from": current,
                                 "to": target})

    def shutdown(self, timeout: float = 30.0) -> None:
        """Stop every consumer and wait for the processes to exit."""
        self.stop(len(self.live()))
        deadline = time.time() + timeout
        for h in self.handles:
            try:
                h.proc.wait(timeout=max(0.1, deadline - time.time()))
            except subprocess.TimeoutExpired:
                h.proc.kill()
            h.log.close()


# ----------------------------------------------------------------------------- delays


def startup_delays(scaler: Scaler, events: list[dict[str, Any]]) -> list[dict[str, float]]:
    """Per spawned consumer: spawn→ready (process + client init) and spawn→first assignment."""
    ready, first_assign = {}, {}
    for e in events:
        if e.get("ev") == "ready":
            ready.setdefault(e["cid"], e["t"])
        elif e.get("ev") == "assigned":
            first_assign.setdefault(e["cid"], e["t"])
    out = []
    for h in scaler.handles:
        row = {"cid": h.cid, "spawned": h.spawned}
        if h.cid in ready:
            row["ready_s"] = ready[h.cid] - h.spawned
        if h.cid in first_assign:
            row["join_s"] = first_assign[h.cid] - h.spawned
        out.append(row)
    return out


def rebalance_episodes(events: list[dict[str, Any]]) -> list[dict[str, float]]:
    """Group-wide consumption stalls: from the first revoke to when every revoked member
    (still alive) has been re-assigned. Returns ``{"start", "end", "duration"}`` dicts."""
    evs = sorted((e for e in events if e.get("ev") in ("revoked", "assigned", "stopped")),
                 key=lambda e: e["t"])
    out, pending, start = [], set(), None
    for e in evs:
        if e["ev"] == "revoked":
            if start is None:
                start = e["t"]
            pending.add(e["cid"])
        elif e["ev"] in ("assigned", "stopped"):
            pending.discard(e["cid"])
            if start is not None and not pending and e["ev"] == "assigned":
                out.append({"start": start, "end": e["t"], "duration": e["t"] - start})
                start = None
    return out
