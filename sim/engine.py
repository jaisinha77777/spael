"""Discrete-time fluid simulator of a Kafka topic consumed by an autoscaled consumer group.

Model
-----
* **Time** advances in ticks of ``dt`` (default 0.1 s). Metrics and controller
  decisions happen at 1-second boundaries.
* **Arrivals.** At each tick, ``rate(t) · dt`` events arrive and are split across the
  P partitions by ``partition_weights`` (uniform by default). Each partition gets one
  *cohort* per tick, with arrivals spread uniformly over the tick.
* **Assignment.** Kafka's RangeAssignor for one topic: partitions are split into
  contiguous blocks, and the first ``P mod N`` consumers get one extra. Consumers beyond
  P own nothing (idle, but they still cost resources). With uneven blocks, the
  effective group capacity is ``c · P / ceil(P / N)``, not ``N · c``.
* **Service.** Each consumer processes ``c`` events/s across its partitions. The budget
  of each tick is split across partitions by water-filling on their backlog, so it is
  work-conserving. Within a partition, events are served FIFO at rate
  ``max(c / k, alloc / interval)``, where k is the number of partitions the consumer owns.
* **Latency.** For an event arriving at ``a`` and served at ``s``, latency is
  ``max(s − a, 0) + 1/c + base_latency``. The cohort geometry (uniform arrivals, linear
  service) gives each served chunk a latency that varies linearly across the chunk. It
  is recorded as two equal-weight point masses, at the 1/4 and 3/4 positions.
* **Scaling.** A scale-up starts consumers that join after ``startup_delay_s``. A scale-down
  removes starting consumers first, then active ones (immediately). Every membership change
  (join or leave) triggers an **eager** rebalance: *all* partitions stop being consumed
  until ``now + rebalance_delay_s``. Overlapping rebalances extend the stall.
* **Resource use** counts active *and* starting consumers (PREREGISTRATION section 2).

All randomness (delay jitter) comes from the run seed, so runs are deterministic.
"""

from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass, field
from typing import Any

import numpy as np
import pandas as pd

from core.control import ControlLoop
from core.interfaces import Observation

_EPS = 1e-9


@dataclass(frozen=True)
class SimConfig:
    """Physical parameters of the simulated system."""

    partitions: int = 12
    capacity_eps: float = 1000.0
    """c: sustainable events/s per consumer."""
    base_latency_ms: float = 5.0
    """Fixed per-event overhead (produce/fetch path) added to every latency."""
    startup_delay_s: float = 5.0
    startup_jitter_s: float = 0.0
    """Uniform ± jitter on each consumer's startup delay."""
    rebalance_delay_s: float = 3.0
    rebalance_jitter_s: float = 0.0
    dt: float = 0.1
    n_initial: int = 1
    drain_max_s: int = 120
    """Max seconds simulated after the trace ends while backlog drains."""
    slo_ms: float = 500.0
    partition_weights: tuple[float, ...] | None = None

    def __post_init__(self) -> None:
        if abs(round(1 / self.dt) * self.dt - 1) > 1e-9:
            raise ValueError("dt must divide 1 second exactly")
        if self.partition_weights is not None and len(self.partition_weights) != self.partitions:
            raise ValueError("partition_weights must have one entry per partition")

    @classmethod
    def from_config(cls, cfg: dict[str, Any]) -> SimConfig:
        """Build from the nested config layout of ``configs/base.yaml``."""
        cons, sim = cfg.get("consumer", {}), cfg.get("sim", {})
        weights = sim.get("partition_weights")
        return cls(
            partitions=cfg["kafka"]["partitions"],
            capacity_eps=cons["capacity_eps"],
            base_latency_ms=cons.get("base_latency_ms", 5.0),
            startup_delay_s=cons["startup_delay_s"],
            startup_jitter_s=cons.get("startup_jitter_s", 0.0),
            rebalance_delay_s=cons["rebalance_delay_s"],
            rebalance_jitter_s=cons.get("rebalance_jitter_s", 0.0),
            dt=sim.get("dt", 0.1),
            n_initial=sim.get("n_initial", 1),
            drain_max_s=sim.get("drain_max_s", 120),
            slo_ms=cfg["slo"]["p95_latency_ms"],
            partition_weights=tuple(weights) if weights else None,
        )


@dataclass
class SimResult:
    """Output of one simulator run."""

    timeseries: pd.DataFrame
    """One row per second (see :meth:`Simulator.run` for the columns)."""
    latencies_ms: np.ndarray
    """Latency point masses (ms) for every served chunk."""
    latency_weights: np.ndarray
    """Event counts for each point mass."""
    latency_second: np.ndarray
    """Second in which each point mass completed."""
    events: list[dict[str, Any]] = field(default_factory=list)
    """Scaling and rebalance log."""
    trace_end_s: int = 0


def range_assignment(partitions: int, n: int) -> list[list[int]]:
    """Kafka RangeAssignor for one topic: contiguous blocks, first ``P mod n`` get one extra."""
    if n <= 0:
        return []
    owners = min(n, partitions)
    base, extra = divmod(partitions, owners)
    out, p = [], 0
    for i in range(owners):
        size = base + (1 if i < extra else 0)
        out.append(list(range(p, p + size)))
        p += size
    return out


def effective_capacity(partitions: int, n: int, c: float) -> float:
    """Max sustainable group throughput under uniform keys and range assignment."""
    if n <= 0:
        return 0.0
    return c * partitions / math.ceil(partitions / min(n, partitions))


def waterfill(demands: list[float], budget: float) -> list[float]:
    """Split ``budget`` across ``demands`` max-min fairly; nobody gets more than it needs."""
    alloc = [0.0] * len(demands)
    order = sorted(range(len(demands)), key=demands.__getitem__)
    remaining = budget
    for i, j in enumerate(order):
        share = remaining / (len(order) - i)
        a = min(demands[j], share)
        alloc[j] = a
        remaining -= a
    return alloc


def weighted_quantile(values: np.ndarray, weights: np.ndarray, q: float) -> float:
    """Quantile of a weighted sample (inverted CDF, without interpolation)."""
    if len(values) == 0:
        return math.nan
    order = np.argsort(values)
    v, w = values[order], weights[order]
    cum = np.cumsum(w)
    return float(v[np.searchsorted(cum, q * cum[-1], side="left").clip(max=len(v) - 1)])


class _Cohort:
    """Events that arrived uniformly over ``[a0, a0 + w]``; ``done`` = fraction served."""

    __slots__ = ("a0", "w", "n", "done")

    def __init__(self, a0: float, w: float, n: float) -> None:
        self.a0, self.w, self.n, self.done = a0, w, n, 0.0

    @property
    def remaining(self) -> float:
        return self.n * (1.0 - self.done)


class Simulator:
    """One simulated run: trace → partitions → consumers, driven by a :class:`ControlLoop`."""

    def __init__(
        self, cfg: SimConfig, rates: np.ndarray, loop: ControlLoop, seed: int = 0
    ) -> None:
        self.cfg = cfg
        self.rates = np.asarray(rates, dtype=float)
        self.loop = loop
        self.rng = np.random.default_rng(seed)
        P = cfg.partitions  # noqa: N806
        w = np.ones(P) if cfg.partition_weights is None else np.asarray(cfg.partition_weights)
        self.weights = w / w.sum()
        self.queues: list[deque[_Cohort]] = [deque() for _ in range(P)]
        self.backlog = [0.0] * P  # running total of queued events per partition
        self.active = cfg.n_initial
        self.starting: list[float] = []  # ready times of consumers still starting up
        self.rebalance_until = -math.inf
        self.assignment = range_assignment(P, self.active)
        self.events: list[dict[str, Any]] = []
        self.target = cfg.n_initial

    # ------------------------------------------------------------------ scaling

    def _jitter(self, base: float, jitter: float) -> float:
        return base if jitter <= 0 else max(0.0, base + self.rng.uniform(-jitter, jitter))

    def _rebalance(self, now: float, reason: str) -> None:
        d = self._jitter(self.cfg.rebalance_delay_s, self.cfg.rebalance_jitter_s)
        self.rebalance_until = max(self.rebalance_until, now + d)
        self.assignment = range_assignment(self.cfg.partitions, self.active)
        self.events.append(
            {"t": now, "kind": "rebalance", "reason": reason, "active": self.active,
             "until": self.rebalance_until}
        )

    def apply_target(self, target: int, now: float) -> None:
        """Move the group toward ``target`` consumers (start or stop processes)."""
        target = max(0, int(target))
        self.target = target
        current = self.active + len(self.starting)
        if target > current:
            for _ in range(target - current):
                d = self._jitter(self.cfg.startup_delay_s, self.cfg.startup_jitter_s)
                self.starting.append(now + d)
            self.starting.sort()
            self.events.append({"t": now, "kind": "scale_up", "from": current, "to": target})
        elif target < current:
            remove = current - target
            cancel = min(remove, len(self.starting))
            if cancel:
                self.starting = self.starting[: len(self.starting) - cancel]
            stop = remove - cancel
            self.events.append({"t": now, "kind": "scale_down", "from": current, "to": target})
            if stop:
                self.active -= stop
                self._rebalance(now, "leave")

    def _process_joins(self, now: float) -> None:
        ready = [r for r in self.starting if r <= now + _EPS]
        if ready:
            self.starting = self.starting[len(ready):]
            self.active += len(ready)
            self._rebalance(now, "join")

    # ------------------------------------------------------------------ service

    def _serve_partition(
        self, q: deque[_Cohort], t_start: float, t_end: float, amount: float, mu: float,
        lat_out: list[tuple[float, float]],
    ) -> float:
        """Serve up to ``amount`` events FIFO at rate ``mu`` in ``[t_start, t_end]``."""
        cursor, served = t_start, 0.0
        overhead = 1.0 / self.cfg.capacity_eps + self.cfg.base_latency_ms / 1000.0
        while q and amount - served > _EPS and cursor < t_end - _EPS:
            c = q[0]
            if c.done >= 1.0 - _EPS:  # float residue: treat as fully served
                q.popleft()
                continue
            f0 = c.done
            start = max(cursor, c.a0 + f0 * c.w)
            if start >= t_end - _EPS:
                break
            per_event = 1.0 / mu  # service seconds per event
            arrived_frac = 1.0 if c.w <= 0 else min(1.0, (t_end - c.a0) / c.w)
            f_time = f0 + (t_end - start) * mu / c.n
            f1 = min(1.0, f0 + (amount - served) / c.n, f_time, max(arrived_frac, f0))
            if f1 <= f0 + _EPS:
                break
            take = (f1 - f0) * c.n
            # Waiting time of the event at fraction x: start + (x - f0)·n/mu − (a0 + x·w), ≥ 0.
            for x in (f0 + 0.25 * (f1 - f0), f0 + 0.75 * (f1 - f0)):
                wait = start + (x - f0) * c.n * per_event - (c.a0 + x * c.w)
                lat_out.append((max(wait, 0.0) + overhead, take / 2))
            cursor = max(start + take * per_event, c.a0 + f1 * c.w)
            served += take
            c.done = f1
            if c.done >= 1.0 - _EPS:
                q.popleft()
        return served

    def _serve_tick(self, t0: float, t1: float, lat_out: list[tuple[float, float]]) -> float:
        start = max(t0, self.rebalance_until)
        if start >= t1 - _EPS or self.active <= 0:
            return 0.0
        c, interval = self.cfg.capacity_eps, t1 - start
        total = 0.0
        for parts in self.assignment:
            demands = [self.backlog[p] for p in parts]
            allocs = waterfill(demands, c * interval)
            base_mu = c / len(parts)
            for p, a in zip(parts, allocs, strict=True):
                if a > _EPS:
                    mu = max(base_mu, a / interval)
                    got = self._serve_partition(self.queues[p], start, t1, a, mu, lat_out)
                    q = self.queues[p]
                    self.backlog[p] = max(0.0, self.backlog[p] - got) if q else 0.0
                    total += got
        return total

    # ------------------------------------------------------------------ main loop

    def lag(self) -> float:
        """Total unconsumed events across partitions."""
        return float(sum(self.backlog))

    def _oldest_age(self, now: float) -> float:
        heads = [q[0].a0 + q[0].done * q[0].w for q in self.queues if q]
        return max(0.0, now - min(heads)) if heads else 0.0

    def run(self) -> SimResult:
        """Simulate the whole trace plus the drain tail and return per-second records.

        Columns: ``t, input_rate, processed, lag, n_completed, p50_ms, p95_ms, p99_ms,
        active, starting, target, stall_s, consumer_s, slo_violation, fc_point,
        fc_lower, fc_upper``.
        """
        cfg = self.cfg
        ticks = round(1 / cfg.dt)
        T = len(self.rates)  # noqa: N806
        rows: list[dict[str, Any]] = []
        all_lat: list[np.ndarray] = []
        all_w: list[np.ndarray] = []
        all_sec: list[np.ndarray] = []
        s = 0
        while True:
            rate = self.rates[s] if s < T else 0.0
            sec_lat: list[tuple[float, float]] = []
            processed = stall = consumer_s = 0.0
            for k in range(ticks):
                t0 = s + k * cfg.dt
                t1 = t0 + cfg.dt
                self._process_joins(t0)
                amount = rate * cfg.dt
                if amount > 0:
                    for p, wp in enumerate(self.weights):
                        if wp > 0:
                            self.queues[p].append(_Cohort(t0, cfg.dt, amount * wp))
                            self.backlog[p] += amount * wp
                processed += self._serve_tick(t0, t1, sec_lat)
                stall += max(0.0, min(t1, self.rebalance_until) - t0)
                consumer_s += (self.active + len(self.starting)) * cfg.dt

            now = s + 1.0
            lag = self.lag()
            if sec_lat:
                lat = np.array([x[0] for x in sec_lat]) * 1000.0
                w = np.array([x[1] for x in sec_lat])
                p50, p95, p99 = (weighted_quantile(lat, w, q) for q in (0.5, 0.95, 0.99))
                n_done = float(w.sum())
                all_lat.append(lat)
                all_w.append(w)
                all_sec.append(np.full(len(lat), s))
            else:
                p50 = p95 = p99 = math.nan
                n_done = 0.0
            lagging = lag > 0.5
            violation = (n_done > 0.5 and p95 > cfg.slo_ms) or (n_done <= 0.5 and lagging)
            obs_p95 = p95 if n_done > 0.5 else (self._oldest_age(now) * 1000 if lagging else 0.0)
            obs = Observation(
                t=now,
                input_rate=float(rate),
                lag=int(round(lag)),
                p95_latency_ms=float(obs_p95),
                active_consumers=self.active,
                cpu_util=processed / (self.active * cfg.capacity_eps) if self.active else 0.0,
            )
            # State during second s is snapshotted *before* the decision taken at s + 1.
            active, starting = self.active, len(self.starting)
            target = self.loop.step(obs)
            if target is not None:
                self.apply_target(target, now)
            fc = self.loop.last_forecast
            rows.append({
                "t": s, "input_rate": rate, "processed": processed, "lag": lag,
                "n_completed": n_done, "p50_ms": p50, "p95_ms": p95, "p99_ms": p99,
                "active": active, "starting": starting, "target": self.target,
                "stall_s": stall, "consumer_s": consumer_s, "slo_violation": bool(violation),
                "fc_point": fc.point if fc else math.nan,
                "fc_lower": fc.lower if fc else math.nan,
                "fc_upper": fc.upper if fc else math.nan,
            })
            s += 1
            if s >= T and (not lagging or s >= T + cfg.drain_max_s):
                break

        cat = (lambda xs: np.concatenate(xs) if xs else np.array([]))  # noqa: E731
        return SimResult(
            timeseries=pd.DataFrame(rows),
            latencies_ms=cat(all_lat),
            latency_weights=cat(all_w),
            latency_second=cat(all_sec),
            events=self.events,
            trace_end_s=T,
        )
