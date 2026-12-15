#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Reference model of FO-05 workload leader balancing.

This ports the decision rules of `crates/cellar-logic/raft_leader_load.rs` to
Python and drives them with a synthetic workload on the five-node, 500-cell
reference fleet from the fleet-operations planning details. It estimates what
the planner can recover; it measures nothing about a real fleet.

Ported rules: the initial policy (10 s windows, a five-point gap held for three
windows, a one-point uncertainty margin, one attempt per node per 5 s, a 60 s
group cooldown), at most one outstanding action, observation in the first
window that starts after settlement, suppression of unsupported moves, and the
exact lexicographic `(P, E)` acceptance test. The pause gate is not modelled:
the synthetic fleet reports no latency or backlog pressure.

Workload model, from the planning details' role costs: every voter pays its
group's follower-equivalent apply work and the leader also pays incremental
execution work. Cell popularity follows a Zipf law in shuffled order, so leader
counts are exactly equal (100 per node) while leader work is not. A count-only
balancer therefore makes no move in this fleet.
"""

import argparse
import itertools
import json
import random
import statistics
import sys
from collections import deque

BASIS_POINTS = 10_000
WINDOW_MS = 10_000
TRANSFER_MS = 1_000

INITIAL_POLICY = {
    "trigger_gap_basis_points": 500,
    "trigger_windows": 3,
    "uncertainty_basis_points": 100,
    "node_attempt_interval_ms": 5_000,
    "group_cooldown_ms": 60_000,
    "support_basis_points": 5_000,
    "suppress_ms": 600_000,
}


def fleet(nodes, cells):
    """Equal voter sets and exactly equal leader counts, as in the reference
    fixture. Each voter set's groups split their leaders as evenly as
    possible; a bounded search picks which members take the extra leaders so
    every node leads the same number of groups."""
    triples = list(itertools.combinations(range(nodes), 3))
    if cells % len(triples) or cells % nodes:
        raise ValueError("cells must divide evenly across every voter set and node")
    per_set, extra = divmod(cells // len(triples), 3)
    target = cells // nodes
    choices = list(itertools.combinations(range(3), extra))
    totals = [0] * nodes
    picked = []

    def search(index):
        if index == len(triples):
            return all(total == target for total in totals)
        triple = triples[index]
        for seats in choices:
            shares = [per_set + (seat in seats) for seat in range(3)]
            if all(totals[node] + share <= target for node, share in zip(triple, shares)):
                for node, share in zip(triple, shares):
                    totals[node] += share
                picked.append(shares)
                if search(index + 1):
                    return True
                picked.pop()
                for node, share in zip(triple, shares):
                    totals[node] -= share
        return False

    if not search(0):
        raise ValueError("no equal leader assignment for this fleet")
    voters, leaders = [], []
    for triple, shares in zip(triples, picked):
        for node, share in zip(triple, shares):
            for _ in range(share):
                voters.append(list(triple))
                leaders.append(node)
    return voters, leaders


def workload(rng, cells, nodes, zipf, leader_ratio, utilization, capacity, fixed_share):
    """Per-group follower and leader work at the mean of each window."""
    weights = [1 / (rank + 1) ** zipf for rank in range(cells)]
    rng.shuffle(weights)
    fixed = int(capacity * fixed_share)
    budget = nodes * capacity * utilization - nodes * fixed
    unit = budget / (sum(weights) * (leader_ratio + 3))
    follower = [weight * unit for weight in weights]
    leader = [weight * unit * leader_ratio for weight in weights]
    return fixed, follower, leader


def pressure_bp(demand, capacity):
    return demand * BASIS_POINTS // capacity


def project(demands, capacity, source, target, moved):
    """The predicted peak after the move, or None if `(P, E)` does not fall.

    Equal capacities make every pressure comparison a demand comparison, as
    the Rust cross-multiplication reduces to for this fleet.
    """
    after = list(demands)
    after[source] -= moved
    after[target] += moved
    before_peak, after_peak = max(demands), max(after)
    if after_peak > before_peak:
        return None
    if after_peak < before_peak:
        return after_peak
    energy_before = demands[source] ** 2 + demands[target] ** 2
    energy_after = after[source] ** 2 + after[target] ** 2
    return after_peak if energy_after < energy_before else None


class Balancer:
    def __init__(self, policy, capacity):
        self.policy = policy
        self.capacity = capacity
        self.streak = deque(maxlen=policy["trigger_windows"])
        self.latest = None
        self.attempts = {}
        self.pending = None
        self.suppressed = {}
        self.last_transfer = {}
        self.unsupported = 0

    def observe(self, start_ms, demands, now_ms):
        self.streak.append([pressure_bp(demand, self.capacity) for demand in demands])
        self.latest = demands
        if self.pending and self.pending[0] == "settled" and start_ms >= self.pending[2]:
            move = self.pending[1]
            observed = max(0, move["source_demand"] - demands[move["source"]])
            if observed * BASIS_POINTS < move["moved"] * self.policy["support_basis_points"]:
                self.suppressed[move["group"]] = now_ms + self.policy["suppress_ms"]
                self.unsupported += 1
            self.pending = None

    def gap(self, source, target):
        gap = self.policy["trigger_gap_basis_points"]
        return len(self.streak) == self.streak.maxlen and all(
            window[source] - window[target] >= gap for window in self.streak
        )

    def allowed(self, node, now_ms):
        at = self.attempts.get(node)
        return at is None or now_ms - at >= self.policy["node_attempt_interval_ms"]

    def plan(self, voters, leaders, leader_work, now_ms):
        if self.pending or len(self.streak) < self.streak.maxlen:
            return None
        best = None
        for group, members in enumerate(voters):
            if (
                now_ms - self.last_transfer.get(group, -10**12) < self.policy["group_cooldown_ms"]
                or self.suppressed.get(group, 0) > now_ms
            ):
                continue
            source = leaders[group]
            moved = leader_work[group]
            for target in members:
                if target == source or not self.gap(source, target):
                    continue
                peak = project(self.latest, self.capacity, source, target, moved)
                if peak is None:
                    continue
                if moved * BASIS_POINTS < self.policy["uncertainty_basis_points"] * self.capacity:
                    continue
                if not (self.allowed(source, now_ms) and self.allowed(target, now_ms)):
                    continue
                key = (peak, -moved, group, target)
                if best is None or key < best[0]:
                    best = (key, {
                        "group": group,
                        "source": source,
                        "target": target,
                        "moved": moved,
                        "source_demand": self.latest[source],
                    })
        if best is None:
            return None
        move = best[1]
        self.attempts[move["source"]] = now_ms
        self.attempts[move["target"]] = now_ms
        self.pending = ("admitted", move)
        return move

    def settle(self, now_ms):
        self.last_transfer[self.pending[1]["group"]] = now_ms
        self.pending = ("settled", self.pending[1], now_ms)


def lower_bound(nodes, voters, leaders, fixed, follower, leader, capacity):
    """A bound no leader assignment can beat. It need not be achievable."""
    demand = [fixed] * nodes
    for group, members in enumerate(voters):
        for node in members:
            demand[node] += follower[group]
    # Each node pays its unmovable demand; the leader work is shared at best evenly.
    total = sum(demand) + sum(leader)
    fixed_floor = max(demand)
    # The hottest group's leader work must sit on one of its voters.
    hottest = max(range(len(voters)), key=lambda group: leader[group])
    hot_floor = min(demand[node] for node in voters[hottest]) + leader[hottest]
    return max(total / nodes, fixed_floor, hot_floor) / capacity


def offline_peak(nodes, voters, leaders, fixed, follower, leader, capacity, limit=10_000):
    """Noiseless `(P, E)` descent without hysteresis, margins or rate limits.

    A local optimum of the same acceptance test: the reference the online
    planner is judged against. Returns the peak and the transfers it used.
    """
    leaders = list(leaders)
    demands = [fixed] * nodes
    for group, members in enumerate(voters):
        for node in members:
            demands[node] += follower[group]
        demands[leaders[group]] += leader[group]
    for step in range(limit):
        best = None
        for group, members in enumerate(voters):
            source = leaders[group]
            for target in members:
                if target == source:
                    continue
                peak = project(demands, capacity, source, target, leader[group])
                if peak is None:
                    continue
                after = list(demands)
                after[source] -= leader[group]
                after[target] += leader[group]
                key = (peak, sum(value * value for value in after), group, target)
                if best is None or key < best[0]:
                    best = (key, group, source, target)
        if best is None:
            return max(demands) / capacity, step
        _, group, source, target = best
        demands[source] -= leader[group]
        demands[target] += leader[group]
        leaders[group] = target
    raise RuntimeError("offline descent did not converge")


def simulate(seed, nodes=5, cells=500, zipf=1.0, leader_ratio=2.0, utilization=0.6,
             noise=0.05, minutes=60, balance=True, policy=INITIAL_POLICY,
             capacity=WINDOW_MS * 1_000, fixed_share=0.05):
    """Run one seeded scenario. Capacity is one vCPU, in CPU µs per window."""
    rng = random.Random(seed)
    voters, leaders = fleet(nodes, cells)
    fixed, follower, leader = workload(
        rng, cells, nodes, zipf, leader_ratio, utilization, capacity, fixed_share)
    reference_peak, reference_transfers = offline_peak(
        nodes, voters, leaders, fixed, follower, leader, capacity)
    balancer = Balancer(policy, capacity)
    moved_groups = []
    peaks = []
    # A transfer settles TRANSFER_MS into the next window; the window charges
    # the leader work pro rata to the old and new leader.
    change = None
    for index in range(minutes * 60_000 // WINDOW_MS):
        start, end = index * WINDOW_MS, (index + 1) * WINDOW_MS
        scale = [max(0.0, rng.gauss(1.0, noise)) for _ in range(cells)]
        demands = [float(fixed)] * nodes
        leader_work = [0] * cells
        for group, members in enumerate(voters):
            for node in members:
                demands[node] += follower[group] * scale[group]
            work = leader[group] * scale[group]
            leader_work[group] = int(work)
            if change and change[0] == group:
                share = TRANSFER_MS / WINDOW_MS
                demands[change[1]] += work * share
                demands[leaders[group]] += work * (1 - share)
            else:
                demands[leaders[group]] += work
        change = None
        demands = [int(demand) for demand in demands]
        peaks.append(max(demands) / capacity)
        if not balance:
            continue
        balancer.observe(start, demands, end)
        move = balancer.plan(voters, leaders, leader_work, end)
        if move:
            balancer.settle(end + TRANSFER_MS)
            change = (move["group"], move["source"])
            leaders[move["group"]] = move["target"]
            moved_groups.append((end, move["group"]))
    warm = balancer.policy["trigger_windows"]
    tail = 30  # the final five minutes
    counts = {}
    for _, group in moved_groups:
        counts[group] = counts.get(group, 0) + 1
    return {
        "initial_peak": statistics.fmean(peaks[:warm]),
        "final_peak": statistics.fmean(peaks[-tail:]),
        "lower_bound": lower_bound(nodes, voters, leaders, fixed, follower, leader, capacity),
        "offline_peak": reference_peak,
        "offline_transfers": reference_transfers,
        "mean_utilization": utilization,
        "transfers": len(moved_groups),
        "groups_moved_twice": sum(1 for count in counts.values() if count > 1),
        "last_transfer_s": moved_groups[-1][0] / 1000 if moved_groups else 0.0,
        "unsupported": balancer.unsupported,
    }


def summarize(runs):
    def stat(key):
        values = [run[key] for run in runs]
        return {
            "median": statistics.median(values),
            "min": min(values),
            "max": max(values),
        }

    keys = ["initial_peak", "final_peak", "offline_peak", "lower_bound",
            "offline_transfers", "transfers",
            "groups_moved_twice", "last_transfer_s", "unsupported"]
    summary = {key: stat(key) for key in keys}
    reductions = [
        (run["initial_peak"] - run["final_peak"]) / run["initial_peak"] for run in runs
    ]
    recovered = [
        (run["initial_peak"] - run["final_peak"])
        / max(run["initial_peak"] - run["lower_bound"], 1e-12) for run in runs
    ]
    summary["peak_reduction"] = {
        "median": statistics.median(reductions),
        "min": min(reductions),
        "max": max(reductions),
    }
    summary["share_of_reducible_gap_recovered"] = {
        "median": statistics.median(recovered),
        "min": min(recovered),
        "max": max(recovered),
    }
    offline = [
        (run["initial_peak"] - run["final_peak"])
        / max(run["initial_peak"] - run["offline_peak"], 1e-12) for run in runs
    ]
    summary["share_of_offline_reduction_recovered"] = {
        "median": statistics.median(offline),
        "min": min(offline),
        "max": max(offline),
    }
    return summary


SCENARIOS = [
    {"name": "zipf-0.8", "zipf": 0.8, "leader_ratio": 2.0},
    {"name": "zipf-1.0", "zipf": 1.0, "leader_ratio": 2.0},
    {"name": "zipf-1.2", "zipf": 1.2, "leader_ratio": 2.0},
    {"name": "leader-1x", "zipf": 1.0, "leader_ratio": 1.0},
    {"name": "leader-4x", "zipf": 1.0, "leader_ratio": 4.0},
]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seeds", type=int, default=20)
    parser.add_argument("--minutes", type=int, default=60)
    args = parser.parse_args(argv)
    if not 1 <= args.seeds <= 1_000 or not 1 <= args.minutes <= 1_440:
        parser.error("seeds must be 1-1000 and minutes 1-1440")
    results = {}
    for scenario in SCENARIOS:
        options = {key: value for key, value in scenario.items() if key != "name"}
        runs = [simulate(seed, minutes=args.minutes, **options) for seed in range(args.seeds)]
        results[scenario["name"]] = summarize(runs)
    json.dump({"seeds": args.seeds, "minutes": args.minutes, "scenarios": results},
              sys.stdout, indent=2, sort_keys=True)
    print()


if __name__ == "__main__":
    main()
