"""Consumer-group capacity under Kafka range assignment (pure functions, no Kafka imports).

With P partitions, uniform keys and the RangeAssignor, N consumers own blocks of
``floor(P/N)`` or ``ceil(P/N)`` partitions. The busiest consumer saturates first, so
the group sustains at most ``c · P / ceil(P/N)`` events/s, not ``N · c``. Only some N
values raise that limit (for P = 12: 1, 2, 3, 4, 6, 12). Those are the *useful sizes*.
These results assume uniform keys and range assignment. The testbed checks them.
"""

from __future__ import annotations

import math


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


def useful_sizes(partitions: int) -> list[int]:
    """Values of N in ``1..P`` at which effective capacity strictly increases."""
    out, best = [], 0.0
    for n in range(1, partitions + 1):
        cap = effective_capacity(partitions, n, 1.0)
        if cap > best + 1e-12:
            out.append(n)
            best = cap
    return out
