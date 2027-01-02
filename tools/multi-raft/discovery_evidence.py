# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Independent checks for local, paired Fleet discovery process runs."""

from collections import Counter
import math
import random
import re

import trial_clock


MODES = ("active", "targeted")
WINDOWS = ("first", "steady", "drained", "gossip_off", "isolated", "directory_off",
           "restored", "hot", "stall", "crashed", "replacement")
BARRIERS = ("initial", "disabled", "resumed", "replaced")
COUNTERS = ("get", "head", "put", "directory_reads", "directory_misses", "lease_reads", "blocked", "read_range_bytes", "put_payload_bytes")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def schedule(seed, callers, calls, network=False, burst=1):
    """Make the request inventory before attempting any joins."""
    rng = random.Random(seed)
    plan = {}
    windows = WINDOWS[:2] + ("delay", "drop", "heal") + WINDOWS[2:] if network else WINDOWS
    for name in windows:
        if name == "isolated" and callers == 1:
            continue
        size = 1 if name in ("first", "isolated", "directory_off", "stall") else calls
        order = list(range(callers))
        rng.shuffle(order)
        plan[name] = {f"node-{i}": [f"{name}-{i}-{j}" for j in range(size)]
                      for i in order}
    if burst > 1:
        # Repeat the same hot load with concurrent calls. Do not perturb
        # the seeded order in any of the serial control windows.
        tail = {key: plan.pop(key) for key in ("stall", "crashed", "replacement")}
        plan["burst"] = {node: [item.replace("hot-", "burst-") for item in ids]
                         for node, ids in plan["hot"].items()}
        plan.update(tail)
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


def check_window(name, plan, window, providers, live, width=1):
    """Check the exact issue schedule against both ends of the RPC."""
    calls, receipts = window["calls"], window["receipts"]
    require(set(calls) == set(plan), f"{name} missing caller")
    require(set(receipts) == set(live), f"{name} missing provider ledger")
    accepted = {node: [] for node in live}
    by_generation = {generation: node for node, generation in providers.items()}
    times, refused = [], []
    def blocked_caller(caller):
        return name == "directory_off" or (name == "isolated" and caller == "node-0")

    for caller, ids in plan.items():
        rows = calls[caller]
        require([row["issued"] for row in rows] == ids, f"{name} schedule mismatch")
        for row in rows:
            if blocked_caller(caller):
                refused.append(row["us"])
                require(row.get("error") == "Unavailable" and row.get("outcome") == "not_committed"
                        and "generation" not in row and "id" not in row,
                        "authority outage did not refuse before dispatch")
                continue
            if name == "stall":
                require(row["sent_us"] < window["resume_us"] <= row["completed_us"],
                        "stalled provider did not span request")
            times.append(row["us"])
            node = by_generation.get(row.get("generation"))
            require(node in accepted and row.get("id") == row["issued"] and "error" not in row,
                    f"{name} wrong identity, response or outcome")
            accepted[node].append(row["issued"])
    for node, ids in accepted.items():
        require(Counter(receipts[node]) == Counter(ids), f"{name} handler receipt mismatch")
    before, after = window["before"], window["after"]
    require(set(before) == set(after) == set(plan) | live, f"{name} incomplete counters")
    counters = Counter()
    caller_reads = misses = 0
    for node in before:
        for op in COUNTERS:
            initial, final = before[node][op], after[node][op]
            require(type(initial) is int and type(final) is int and 0 <= initial <= final,
                    f"{name} invalid counter for {node}")
            counters[op] += final - initial
        if node in plan:
            reads = after[node]["directory_reads"] - before[node]["directory_reads"]
            blocked = after[node]["blocked"] - before[node]["blocked"]
            missing = after[node]["directory_misses"] - before[node]["directory_misses"]
            require(0 <= missing <= reads and reads > 0
                    and (blocked == reads if blocked_caller(node) else blocked == 0),
                    f"{name} missing directory evidence for {node}")
            if not blocked_caller(node):
                # Every serial assignment or concurrent wave needs its own
                # selection and independent post-challenge confirmation.
                groups = math.ceil(len(plan[node]) / width)
                require(reads - missing >= 2 * groups, "missing authoritative checks")
                caller_reads += reads
                misses += missing
    require(counters["get"] > 0 and (counters["blocked"] >= len(refused)
            if refused else counters["blocked"] == 0), f"{name} missing directory evidence")
    reads = counters["get"] + counters["head"]
    return dict(scheduled=len(times) + len(refused), verified=len(times),
                reads_per_success=reads / len(times) if times else None,
                caller_directory_reads_per_success=caller_reads / len(times) if times else None,
                caller_directory_misses=misses,
                refused=len(refused), latency_us=latency(times) if times else None,
                refusal_us=latency(refused) if refused else None,
                handler_hits={node: len(ids) for node, ids in accepted.items()},
                adapter_attempts=counters)


def verify_trial(config, mode, trial):
    count, callers = config["nodes"], config["callers"]
    names = [f"node-{i}" for i in range(count)]
    victim = names[callers]
    require(trial["reaped"] is True, "unreaped participants")
    trial_clock.verify(trial["clock"])
    agents = trial["starts"]
    require([a["node"] for a in agents] == names + [victim], "incomplete starter inventory")
    require(all(a["fences"] == a["failed_seals"] == 0 for a in agents),
            "unexpected self-fence or failed log seal")
    stopped = [item["pid"] for item in trial["shutdown"]]
    require(len({a["pid"] for a in agents[:-1]}) == count
            and len(set(stopped)) == count, "shared participant process")
    for item in trial["shutdown"]:
        require(item["exit"] == 0 and all(item["report"].get(key) is True
                for key in ("stopped", "log_quiesced", "durability_closed")),
                "incomplete shutdown proof")
    require(all(a["generation"] for a in agents)
            and len({a["generation"] for a in agents}) == count + 1, "generation reused")
    require(trial["killed"] == agents[callers]["pid"], "wrong process killed")
    require(sorted(stopped) == sorted(a["pid"] for i, a in enumerate(agents) if i != callers),
            "missing shutdown confirmation")
    barriers = trial["barriers"]
    network = config.get("network", False)
    labels = ("initial", "healed", *BARRIERS[1:]) if network else BARRIERS
    if network:
        for field in ("delayed", "dropped", "reply_bytes"):
            value = trial["relay"].get(field, 0)
            require(value > 0 if mode == "active" else value == 0, "unobserved relay phase")
    require(list(barriers) == list(labels), "missing convergence barrier")
    for label, entry in barriers.items():
        require(0 <= entry["wait_us"] <= 45_000_000, f"{label} convergence deadline exceeded")
        require(converged(entry["snapshot"], names, mode == "active" and label != "disabled"),
                f"{label} incomplete or stale discovery")
    if mode == "active":
        old, resumed, new = [barriers[label]["snapshot"] for label in ("initial", "resumed", "replaced")]
        require(all(old[n]["session"] != resumed[n]["session"] for n in names)
                and resumed[victim]["session"] != new[victim]["session"], "stale discovery session")
    burst = config.get("burst", 1)
    require(type(burst) is int and 1 <= burst <= 16 and burst * callers <= 32
            and config["calls"] % burst == 0, "invalid burst configuration")
    plan = schedule(config["seed"], callers, config["calls"], network, burst)
    require(list(trial["windows"]) == list(plan), "incomplete fault schedule")
    require(trial["schedule"] == plan, "plan drift")
    summary = {}
    original = {a["node"]: a["generation"] for a in agents[callers:-1]}
    interruption = trial["interruption"]
    response = interruption["response"]
    require(interruption["issued"] == "interrupt-after-entry"
            and interruption["entries"] == [interruption["issued"]]
            and interruption["other_receipts"] == {node: [] for node in original if node != victim}
            and response.get("outcome") == "unknown" and response.get("error") == "Unavailable"
            and "id" not in response and "generation" not in response,
            "lost reply was replayed or classified as safe")
    if config["store"] == "rustfs":
        counts, versions = trial["provider"], trial["versions"]
        require(counts["directory_versions"] == versions["versions"] > 0
                and counts["directory_bytes"] == versions["current_bytes"] + versions["historical_bytes"] > 0,
                "unreconciled publication versions")
    for name, window in trial["windows"].items():
        live = set(original)
        eligible = original.copy()
        if name == "first":
            live = {victim}
            eligible = {victim: original[victim]}
        if name in ("hot", "burst", "stall"):
            eligible = {victim: original[victim]}
        if name in ("drained", "crashed"):
            del eligible[victim]
        if name == "crashed":
            live.remove(victim)
        if name == "replacement":
            eligible = {victim: agents[-1]["generation"]}
        # A successful RPC alone cannot distinguish active membership from fallback.
        label = {"steady": "initial", "drained": "healed" if network else "initial",
                 "delay": "initial", "drop": "initial", "heal": "initial", "gossip_off": "disabled",
                 "isolated": "resumed", "directory_off": "resumed", "restored": "resumed", "hot": "resumed", "burst": "resumed", "stall": "resumed",
                 "replacement": "replaced"}.get(name)
        if label:
            expected = {node: row["session"] for node, row in barriers[label]["snapshot"].items()}
            require(window["before_sessions"] == window["after_sessions"] == expected,
                    f"{name} discovery session changed during measurement")
        width = burst if name == "burst" else 1
        summary[name] = check_window(name, plan[name], window, eligible, live, width)

    if config["store"] == "rustfs":
        for name, row in summary.items():
            meter = trial["windows"][name]["provider"]
            attempts = row["adapter_attempts"]
            require(meter.get("directory_reads", 0) == attempts["directory_reads"] - attempts["blocked"],
                    f"{name} unreconciled directory requests")
        observed = sum(w["adapter_attempts"]["directory_reads"] - w["adapter_attempts"]["blocked"]
                       for w in summary.values())
        require(counts["directory_reads"] >= observed > 0, "provider missed directory traffic")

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
    require(config["store"] in ("rustfs", "sqlite") and list(report["trials"]) == config["order"],
            "invalid store or mode order")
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
