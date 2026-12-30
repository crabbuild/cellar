#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Replay identical arrival traces before changing Fleet's production batching defaults.

The candidate must save at least 10% of PUTs on each trace, with no increase
in oldest debt, timeouts or p99 over 105% of control. Simulated timings only.
"""

from bisect import bisect_right
import json
from math import ceil

LIMIT = 8 << 20
INTERVAL = 2000
DEADLINE = 10000


def arrivals():
    yield "sparse", [3001 * n for n in range(40)]
    yield "burst", [5000 * (n // 80) + n % 80 for n in range(800)]
    yield "saturated", [n // 5 for n in range(5000)]


def replay(times, adaptive):
    # Each trace has 16 KiB payloads plus framing and periodic mandatory
    # direct writes. Direct proof has a separate lane and never groups.
    size = (16 << 10) + 96
    latencies = []
    batches = []
    now = index = last_service = 0
    urgent = [i for i in range(len(times)) if i % 37 == 0]
    rows = [t for i, t in enumerate(times) if i % 37]
    while index < len(rows):
        start = max(now, rows[index])
        rate = bisect_right(rows, start) - bisect_right(rows, start - 250)
        age = start - rows[index]
        memory = (4 if len(batches) % 3 == 1 else 8) << 20
        group, target = 1, LIMIT
        if adaptive:
            group = 0 if age or rate < 2 or last_service > 250 else 2
            target = min(memory, LIMIT if rate >= 20 or age >= INTERVAL else LIMIT // 4)
        # Respect the original periodic flush and proof deadlines. The
        # adaptive target can only cause an earlier cut.
        tick = max(start, (rows[index] // INTERVAL + 1) * INTERVAL)
        end = index
        while (end < len(rows) and rows[end] <= tick and end - index < 4096
               and (end - index + 1) * size + 16 <= target):
            end += 1
        if adaptive and end < len(rows) and rows[end] <= tick:
            tick = max(start, rows[end - 1])
        # Store service is a function of external time, independent of the
        # policy. Both lanes encounter the same upload stall.
        sent = (end - index) * size + 16
        last_service = 20 + sent // 32768 + max(0, 6500 - tick) * (2000 <= tick < 6500)
        now = tick + last_service
        batches.append(sent)
        for t in rows[index:end]:
            latencies.append((now - t, min(now - t, group + 3)))
        index = end
    for i in urgent:
        t = times[i]
        direct = 30 + max(0, 6500 - t) * (2000 <= t < 6500)
        latencies.append((direct, direct))
    p99 = sorted(t for _, t in latencies)[ceil(len(times) * .99) - 1]
    return dict(peer_p99_ms=sorted(t for _, t in latencies[:len(rows)])[ceil(len(rows)*.99)-1] if rows else None,
                puts=len(batches) + len(urgent), direct=len(urgent), rows=len(latencies),
                amplification=round((sum(batches) + len(urgent) * size) / (len(times) * (16 << 10)), 5),
                peak_bytes=max(batches, default=0), oldest_ms=max(d for d, _ in latencies), p99_ms=p99,
                timeouts=sum(t >= DEADLINE for _, t in latencies))


def compare():
    for name, times in arrivals():
        fixed, candidate = (replay(times, variant) for variant in (False, True))
        passed = (candidate["puts"] * 10 <= fixed["puts"] * 9
                  and candidate["oldest_ms"] <= fixed["oldest_ms"]
                  and candidate["timeouts"] <= fixed["timeouts"]
                  and candidate["p99_ms"] * 100 <= fixed["p99_ms"] * 105)
        yield dict(trace=name, fixed=fixed, adaptive=candidate, passed=passed)


if __name__ == "__main__":
    print(json.dumps(list(compare()), indent=2))
