#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Offline design checks for online-scale-in.md. No runtime or clock simulation."""

from collections import deque
from dataclasses import dataclass, replace
from itertools import permutations
from math import ceil


def check_majorities():
    """Replace all three voters. Check old and new quorums under one failure."""
    initial, target = (0, 1, 2), (3, 4, 5)
    hosts = set(initial + target)
    checks = 0
    for sources in permutations(initial):
        for destinations in permutations(target):
            old = set(initial)
            for source, dest in zip(sources, destinations):
                new = old - {source} | {dest}
                assert len(old) == len(new) == 3 and len(old & new) == 2
                for failed in hosts:
                    live = hosts - {failed}
                    assert len(old & live) >= 2 and len(new & live) >= 2
                    checks += 1
                old = new
            assert old == set(target)
    # A majority across the four-host union is not the joint rule.
    old, new = {0, 1, 2}, {1, 2, 3}
    votes = {1, 2}
    assert len(old & votes) == len(new & votes) == 2 and len(votes) < 3
    votes = {0, 1}
    assert len(old & votes) >= 2 > len(new & votes)
    return checks


@dataclass(frozen=True)
class State:
    excluded: bool = False
    # One permit can arrive late. Only a committed fence makes it unusable.
    permit: str = "none"
    stopped: bool = False


def successors(s, *, ignore_pending):
    if not s.excluded:
        yield "exclude", replace(s, excluded=True)
        if s.permit == "none":
            yield "admit", replace(s, permit="pending")
    if s.permit == "pending":
        yield "deliver", replace(s, permit="bound")
        yield "fence", replace(s, permit="fenced")
    if s.permit == "bound":
        yield "settle removal", replace(s, permit="fenced")
    if s.excluded and not s.stopped and s.permit != "bound":
        if ignore_pending or s.permit != "pending":
            yield "stop", replace(s, stopped=True)


def counterexample(*, ignore_pending):
    """Enumerate the interleavings of one dependency with exclusion and stop."""
    queue = deque([(State(), ())])
    seen = set()
    while queue:
        state, trace = queue.popleft()
        if state in seen:
            continue
        seen.add(state)
        if state.stopped and state.permit == "bound":
            return trace
        for action, new in successors(state, ignore_pending=ignore_pending):
            queue.append((new, trace + (action,)))
    assert State(True, "fenced", True) in seen
    return None


def placement(hosts, keep, groups):
    """Construct a balanced equal-slot fixture in five equally sized zones."""
    assert hosts % 5 == keep % 5 == groups % 5 == 0
    width, retained = hosts // 5, keep // 5
    assert 1 < retained < width and 3 * groups % hosts == 3 * groups % keep == 0
    before, after = [0] * hosts, [0] * hosts
    moved = [0] * 5
    # Every block of five groups contributes three copies in each zone.
    # Each group has distinct zones. Replacements stay in the original zone.
    for block in range(groups // 5):
        for start in range(5):
            for offset in range(3):
                zone = (start + offset) % 5
                base = zone * width
                slot = 3 * block + offset
                source = (slot + zone * (block // width)) % width
                before[base + source] += 1
                if source >= retained:
                    dest = moved[zone] % retained
                    moved[zone] += 1
                else:
                    dest = source
                assert 0 <= dest < retained
                owner = base + dest
                after[owner] += 1
    assert set(before) == {3 * groups // hosts}
    assert all(count == (3 * groups // keep if i % width < retained else 0)
               for i, count in enumerate(after))
    assert sum(moved) == (hosts - keep) * (3 * groups // hosts)
    # Replay one independent failure at a time with bounded scratch space.
    # No other voter of these groups is in the failed host's zone.
    peak = 0
    for owner, copies in enumerate(after):
        if not copies:
            continue
        repairs = [0] * retained
        for i in range(copies):
            spare = (owner % width + 1 + i % (retained - 1)) % retained
            repairs[spare] += 1
        assert repairs[owner % width] == 0 and sum(repairs) == copies
        peak = max(peak, max(repairs))
    assert peak == ceil((3 * groups // keep) / (retained - 1))
    return sum(moved), max(after), peak


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Run without -O so all design assertions are enabled.")
    print("Single-host joint quorum checks:", check_majorities())
    assert counterexample(ignore_pending=False) is None
    unsafe = counterexample(ignore_pending=True)
    assert unsafe is not None
    print("Ignoring pending permits fails:", " -> ".join(unsafe))
    print("hosts keep groups moves final_slots max_extra_slots_after_one_loss")
    for case in [(100, 50, 10_000), (10_000, 8_000, 1_000_000),
                 (10_000, 5_000, 1_000_000)]:
        print(*case, *placement(*case))
