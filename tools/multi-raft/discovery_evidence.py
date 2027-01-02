# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Independent checks for local, paired Fleet discovery process runs."""

from collections import Counter
import math
import random
import re


MODES = ("active", "targeted")
WINDOWS = ("first", "steady", "drained", "gossip_off", "directory_off",
           "restored", "crashed", "replacement")
BARRIERS = ("initial", "disabled", "resumed", "replaced")
COUNTERS = ("get", "head", "put", "directory_reads", "blocked", "read_range_bytes", "put_payload_bytes")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def schedule(seed, callers, calls):
    """Make the request inventory before attempting any joins."""
    rng = random.Random(seed)
    plan = {}
    for name in WINDOWS:
        size = 1 if name in ("first", "directory_off") else calls
        order = list(range(callers))
        rng.shuffle(order)
        plan[name] = {f"node-{i}": [f"{name}-{i}-{j}" for j in range(size)]
                      for i in order}
    return plan


def converged(snapshot, names, enabled):
    if set(snapshot) != set(names):
        return False
    if not enabled:
        return all(row["status"] == "Disabled" and row["session"] is None
                   and row["peers"] == [] and row["inbound"] is None
                   for row in snapshot.values())
    sessions = {row["session"] for row in snapshot.values()}
    if len(sessions) != len(names) or not all(
            isinstance(value, str) and re.fullmatch("[0-9a-f]{32}", value) for value in sessions):
        return False
    for node, row in snapshot.items():
        others = set(names) - {node}
        if (row["status"] != "Published" or sorted(row["peers"]) != sorted(others)
                or not row["inbound"]):
            return False
        peer, nonce = row["inbound"]
        if peer not in others or snapshot[peer]["session"] != nonce:
            return False
    return True


def latency(samples):
    """Nearest ranks over completed requests, with an explicit denominator."""
    values = sorted(samples)
    require(values and all(type(t) is int and t >= 0 for t in values), "invalid timing")
    return {key: values[math.ceil(len(values) * q) - 1]
            for key, q in (("p50", .5), ("p95", .95), ("p99", .99), ("p99.9", .999))}


def check_window(name, plan, window, providers, live):
    """Check the exact issue schedule against both ends of the RPC."""
    calls, receipts = window["calls"], window["receipts"]
    require(set(calls) == set(plan), f"{name} missing caller")
    require(set(receipts) == set(live), f"{name} missing provider ledger")
    accepted = {node: [] for node in live}
    by_generation = {generation: node for node, generation in providers.items()}
    times = []
    for caller, ids in plan.items():
        rows = calls[caller]
        require([row["issued"] for row in rows] == ids, f"{name} schedule mismatch")
        for row in rows:
            times.append(row["us"])
            if name == "directory_off":
                require(row.get("error") == "Unavailable" and row.get("outcome") == "not_committed"
                        and "generation" not in row and "id" not in row,
                        "authority outage did not refuse before dispatch")
                continue
            node = by_generation.get(row.get("generation"))
            require(node in accepted and row.get("id") == row["issued"] and "error" not in row,
                    f"{name} wrong identity, response or outcome")
            accepted[node].append(row["issued"])
    for node, ids in accepted.items():
        require(Counter(receipts[node]) == Counter(ids), f"{name} handler receipt mismatch")
    before, after = window["before"], window["after"]
    require(set(before) == set(after) == set(plan) | live, f"{name} incomplete counters")
    counters = Counter()
    caller_reads = 0
    for node in before:
        for op in COUNTERS:
            initial, final = before[node][op], after[node][op]
            require(type(initial) is int and type(final) is int and 0 <= initial <= final,
                    f"{name} invalid counter for {node}")
            counters[op] += final - initial
        if node in plan:
            reads = after[node]["directory_reads"] - before[node]["directory_reads"]
            blocked = after[node]["blocked"] - before[node]["blocked"]
            require(reads > 0 and (blocked == reads if name == "directory_off" else blocked == 0),
                    f"{name} missing directory evidence for {node}")
            caller_reads += reads
    failed = name == "directory_off"
    require(counters["get"] > 0 and
            (counters["blocked"] >= len(times) if failed else counters["blocked"] == 0),
            f"{name} missing directory evidence")
    reads = counters["get"] + counters["head"]
    return dict(scheduled=len(times), verified=0 if failed else len(times),
                reads_per_success=None if failed else reads / len(times),
                caller_directory_reads_per_success=None if failed else caller_reads / len(times),
                refused=len(times) if failed else 0, latency_us=latency(times),
                handler_hits={node: len(ids) for node, ids in accepted.items()},
                adapter_attempts=counters)


def verify_trial(config, mode, trial):
    count, callers = config["nodes"], config["callers"]
    names = [f"node-{i}" for i in range(count)]
    victim = names[callers]
    require(trial["reaped"] is True, "unreaped participants")
    agents = trial["starts"]
    require([a["node"] for a in agents] == names + [victim], "incomplete starter inventory")
    require(len({a["pid"] for a in agents[:-1]}) == count
            and len(set(trial["stopped"])) == count, "shared participant process")
    require(all(a["generation"] for a in agents)
            and len({a["generation"] for a in agents}) == count + 1, "generation reused")
    require(trial["killed"] == agents[callers]["pid"], "wrong process killed")
    require(sorted(trial["stopped"]) == sorted(a["pid"] for i, a in enumerate(agents) if i != callers),
            "missing shutdown confirmation")
    barriers = trial["barriers"]
    require(list(barriers) == list(BARRIERS), "missing convergence barrier")
    for label, entry in barriers.items():
        require(0 <= entry["wait_us"] <= 45_000_000, f"{label} convergence deadline exceeded")
        require(converged(entry["snapshot"], names, mode == "active" and label != "disabled"),
                f"{label} incomplete or stale discovery")
    if mode == "active":
        old, resumed, new = [barriers[label]["snapshot"] for label in ("initial", "resumed", "replaced")]
        require(all(old[n]["session"] != resumed[n]["session"] for n in names)
                and resumed[victim]["session"] != new[victim]["session"], "stale discovery session")
    plan = schedule(config["seed"], callers, config["calls"])
    require(list(trial["windows"]) == list(WINDOWS), "incomplete fault schedule")
    require(trial["schedule"] == plan, "plan drift")
    summary = {}
    original = {a["node"]: a["generation"] for a in agents[callers:-1]}
    for name, window in trial["windows"].items():
        live = set(original)
        eligible = original.copy()
        if name == "first":
            live = {victim}
            eligible = {victim: original[victim]}
        if name in ("drained", "crashed"):
            del eligible[victim]
        if name == "crashed":
            live.remove(victim)
        if name == "replacement":
            eligible = {victim: agents[-1]["generation"]}
        # A successful RPC alone cannot distinguish active membership from fallback.
        label = {"steady": "initial", "drained": "initial", "gossip_off": "disabled",
                 "directory_off": "resumed", "restored": "resumed",
                 "replacement": "replaced"}.get(name)
        if label:
            expected = {node: row["session"] for node, row in barriers[label]["snapshot"].items()}
            require(window["before_sessions"] == window["after_sessions"] == expected,
                    f"{name} discovery session changed during measurement")
        summary[name] = check_window(name, plan[name], window, eligible, live)

    def first_success(phase, since):
        elapsed = min(rows[0]["completed_us"] for rows in trial["windows"][phase]["calls"].values()) - since
        require(elapsed >= 0, "invalid recovery timing")
        summary[phase]["first_success_us"] = elapsed

    first_success("first", 0)
    first_success("restored", trial["restore_us"])
    first_success("crashed", trial["crash_us"])
    first_success("replacement", agents[-1]["started_us"])
    return summary


def verify(report):
    config = report["config"]
    require(3 <= config["nodes"] <= 32 and 1 <= config["callers"] <= config["nodes"] - 2
            and 1 <= config["calls"] <= 1000, "invalid trial dimensions")
    require(report["environment"] == "local-loopback" and report["machines"] == 1
            and report["multi_machine_gate"] == "open", "local runs cannot qualify multiple machines")
    require(set(report["trials"]) == set(MODES), "missing paired trial")
    return {mode: verify_trial(config, mode, report["trials"][mode]) for mode in MODES}


def replay(report):
    require(report["format"] == 1 and report["passed"] is True and "failure" not in report,
            "missing successful controller result")
    summary = verify(report)
    require(summary == report["summary"], "reported summary differs from observations")
    return summary


if __name__ == "__main__":
    import argparse
    import json
    from pathlib import Path

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    with parser.parse_args().report.open() as artifact:
        summary = replay(json.load(artifact))
    print(json.dumps(summary, indent=2))
