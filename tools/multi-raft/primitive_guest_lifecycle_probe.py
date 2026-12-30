#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Packaged guest checkpoints, alarms, shutdown and managed voter recovery."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import re
import secrets
import shlex
import subprocess
import time

import primitive_coverage as coverage
import primitive_guest_replacement as replacement
from primitive_docker import GUEST_FEATURES, Colima, Docker, allocate_guest_run, preflight, stage_image
from primitive_lab import INITIAL_VOTERS, RunnerError, redact, require
from primitive_port_probe import verify_journal
from primitive_runner import source_manifest, source_revision, stage_verified_guest


DEPLOYMENT = {"target": "sql", "image": "materialized", "minimum": "quorum",
              "namespace": "unmanaged", "occupancy": 1, "guest_storage_retry": True}
ALARM_DEPLOYMENT = {**DEPLOYMENT, "occupancy": 2, "guest_alarm_probe": True}
NAMED_SHUTDOWN_DEPLOYMENT = {**DEPLOYMENT, "guest_named_binding": True, "guest_admission_probe": True}
STANDBY_DEPLOYMENT = {**DEPLOYMENT, "namespace": "managed"}
NAMED_SHUTDOWN_DIGEST = "2cbc4b52aef1c75a9945cdc7bc914d1a80183038628c44f86b5a3548dd3ba76b"
EMPTY = {"checkpoint": None, "neighbor": None, "forbidden_present": False}
PARKED = {"checkpoint": "held", "neighbor": "published", "forbidden_present": False}
GROUP_HISTORY = re.compile(r"(?:probe|sql)/[0-9a-f]{32}/[0-9a-f]{32}")
ALARM_SCOPE = re.compile(r"StorageProbe:[0-9a-f]{64}")
ALARM_SINK = 0
ALARM_DELAY_MS = 12_000
TRANSPORT_LOSS = {52, 55, 56}  # Connected, then the owner stopped the exchange.
PUBLIC_REQUEST_SECONDS = 30  # Same client bound as the packaged storage retry.
OWNER_SAMPLE_SECONDS = 5
OBSERVATION_SECONDS = 90
ADMISSION_LIMIT = 3
ADMISSION_INGRESS_MS = 5_000
SURVIVOR, FOLLOWER, REMOVED, JOINED = range(4)
INITIAL = (SURVIVOR, FOLLOWER, REMOVED)
RECOVERED = (SURVIVOR, FOLLOWER, JOINED)
MINORITY_FAILURE = {"code": "Ambiguous", "outcome": "unknown"}


def admission_usage(raw, expected, *, drained=False):
    usage = json.loads(raw)
    require(isinstance(usage, dict) and set(usage) == {"limit", "active_invocations", "retained_bytes"}
            and all(type(value) is int and value >= 0 for value in usage.values())
            and usage["limit"] == ADMISSION_LIMIT and usage["active_invocations"] == expected
            and (not drained or usage["retained_bytes"] == 0),
            "Guest admission did not prove the configured limit or release the original reservations")
    return usage


def admission_result(output, process, slot):
    lines = output.splitlines()
    require(len(lines) == 13, "Incomplete guest admission cancellation evidence")
    (baseline, full, refusal, refusal_body, first, remaining, second, third, drained,
     fresh, elapsed, clients, marker) = lines
    require(marker == "joined", "Guest admission clients did not join their supervisor")
    baseline = admission_usage(baseline, 0, drained=True)
    full = admission_usage(full, ADMISSION_LIMIT)
    remaining = admission_usage(remaining, ADMISSION_LIMIT - 1)
    drained = admission_usage(drained, 0, drained=True)
    body = json.loads(refusal_body)
    require(refusal == "503 application"
            and body == {"error": "application admission refused", "code": "Overloaded", "outcome": "unknown"},
            "Saturated guest ingress did not return the typed application overload")
    require([first, second, third] == ["143"] * ADMISSION_LIMIT,
            "The original held clients did not exit by the controlled disconnect")
    pids = clients.split()
    require(len(set(pids)) == len(pids) == ADMISSION_LIMIT
            and all(re.fullmatch(r"[1-9][0-9]*", pid) is not None for pid in pids),
            "The admission phase did not own three distinct client transports")
    require(re.fullmatch(r"[0-9]+", elapsed) is not None and int(elapsed) < ADMISSION_INGRESS_MS,
            "Guest admission release was observed after the ingress deadline")
    require(fresh == "true 200", "Fresh public ingress did not recover its admission")
    return {"process": process, "slot": slot, "clients": list(map(int, pids)), "baseline": baseline,
            "full": full, "refusal": {"status": 503, "overload": "application", "body": body},
            "disconnected_client_exit_codes": [143] * ADMISSION_LIMIT,
            "after_first_disconnect": remaining, "drained": drained, "fresh_status": 200,
            "elapsed_ms": int(elapsed)}


def exercise_guest_admission(platform, process, slot):
    """Own all held curl clients in one guest shell across the ingress cut."""
    token = secrets.token_hex(16)
    settings = {
        "directory": f"{platform.root}/admission-{token}",
        "marker": f"X-Cellule-Qualification-Hold: {token}",
        "observer": f"http://{platform.address(slot, 'ingress')}/observe/guest-admission",
        "authorization": f"Authorization: Bearer {platform.secrets['token']}",
        "public": f"http://{platform.address(slot, 'public')}/lifecycle",
        "limit": str(ADMISSION_LIMIT),
        "budget": str(ADMISSION_INGRESS_MS),
    }
    script = "".join(f"{key}={shlex.quote(value)}\n" for key, value in settings.items())
    script += r'''
set -eu
umask 077
mkdir "$directory"
pids=
owned() {
    [ -r "/proc/$1/status" ] &&
        grep -Eq "^PPid:[[:space:]]+$$\$" "/proc/$1/status" &&
        tr '\000' '\n' < "/proc/$1/cmdline" | grep -Fxq -- "$marker"
}
cleanup() {
    for pid in $pids; do
        if owned "$pid"; then kill -TERM "$pid" 2>/dev/null || :; fi
    done
    for pid in $pids; do wait "$pid" 2>/dev/null || :; done
    rm -f -- "$directory/refusal"
    rmdir -- "$directory"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
usage() {
    curl --noproxy '*' --silent --show-error --fail --max-time "$1" --config - "$observer" <<END_CONFIG
header = "$authorization"
END_CONFIG
}
monotonic_ms() {
    awk '{printf "%.0f", $1 * 1000}' /proc/uptime
}
await_active() {
    while [ "$(monotonic_ms)" -lt "$deadline" ]; do
        if sample=$(usage 0.5) &&
            printf '%s\n' "$sample" | grep -Eq "\"active_invocations\":[[:space:]]*$1([,}])"; then
            if [ "$1" -ne 0 ] ||
                printf '%s\n' "$sample" | grep -Eq '"retained_bytes":[[:space:]]*0([,}])'; then
                printf '%s\n' "$sample"
                return 0
            fi
        fi
        sleep 0.02
    done
    echo "Guest admission did not reach $1 active invocations before the ingress deadline" >&2
    return 1
}
disconnect() {
    owned "$1"
    kill -TERM "$1"
    if wait "$1"; then return 1; else client_exit=$?; fi
    [ "$client_exit" -eq 143 ]
}
deadline=$(($(monotonic_ms) + budget))
baseline=$(await_active 0)
started=$(monotonic_ms)
deadline=$((started + budget))
index=0
while [ "$index" -lt "$limit" ]; do
    curl --noproxy '*' --silent --show-error --max-time 10 --header "$marker" \
        "$public/admission-hold" >/dev/null &
    pids="$pids $!"
    index=$((index + 1))
done
set -- $pids
full=$(await_active "$limit")
for pid in $pids; do owned "$pid"; done
left=$((deadline - $(monotonic_ms)))
[ "$left" -gt 0 ]
timeout=$(awk -v ms="$left" 'BEGIN {printf "%.3f", ms / 1000}')
refusal=$(curl --noproxy '*' --silent --show-error --max-time "$timeout" \
    --output "$directory/refusal" --write-out '%{http_code} %header{x-cellule-overload}' \
    "$public/admission-ready")
[ "$refusal" = '503 application' ]
disconnect "$1"
first=$client_exit
remaining=$(await_active "$((limit - 1))")
owned "$2"
owned "$3"
disconnect "$2"
second=$client_exit
disconnect "$3"
third=$client_exit
drained=$(await_active 0)
elapsed=$(($(monotonic_ms) - started))
[ "$elapsed" -lt "$budget" ]
fresh=$(curl --noproxy '*' --silent --show-error --max-time 5 \
    --write-out ' %{http_code}' "$public/admission-ready")
trap - EXIT
refusal_body=$(cat "$directory/refusal")
cleanup
printf '%s\n' "$baseline" "$full" "$refusal" "$refusal_body" "$first" "$remaining" \
    "$second" "$third" "$drained" "$fresh" "$elapsed" "$1 $2 $3" 'joined'
'''
    require(request(platform, slot, "/lifecycle/admission-ready") == (0, 200, True),
            "The public admission readiness test did not warm its voter")
    return admission_result(platform.lab.run(script, timeout=20), process, slot)


def request(platform, slot, path, *, method="GET", observer=False, payload=None, deadline=None,
            decode_non_200=False):
    port = "ingress" if observer else "public"
    url = f"http://{platform.address(slot, port)}{path}"
    timeout = OWNER_SAMPLE_SECONDS if observer else PUBLIC_REQUEST_SECONDS
    if deadline is not None:
        timeout = min(timeout, int((deadline - time.monotonic()) * 1000) / 1000)
        require(timeout > 0, "The lifecycle request budget expired")
    command = (f"curl --noproxy '*' --silent --show-error --max-time {timeout:.3f} --request {method} "
               f"--write-out '\n%{{http_code}}' {shlex.quote(url)}")
    if payload is not None:
        command += f" --header 'content-type: application/json' --data-binary {shlex.quote(json.dumps(payload))}"
    if observer:
        command += (f" --config - <<'END_CONFIG'\n"
                    f'header = "Authorization: Bearer {platform.secrets["token"]}"\nEND_CONFIG\n')
    # Colima normalizes nonzero guest exits to one. Carry curl's exit through
    # stdout alongside its HTTP status, including a head received before failure.
    command += "\nprintf '\\n%s' \"$?\""
    launcher_exit, out, _ = platform.lab.guest(command, timeout=timeout + 2)
    if launcher_exit:
        return 1, None, None
    body, raw_status, raw_exit = out.rsplit(b"\n", 2)
    transport_exit, status = int(raw_exit), int(raw_status) or None
    if transport_exit:
        return transport_exit, status, None
    return 0, status, json.loads(body) if body and (status == 200 or decode_non_200) else None


def observe_profiles(platform, slots, deployment, *, expected=None, members=(1, 2, 3)):
    groups = expected
    voters = sorted(members)
    for slot in slots:
        code, status, view = request(platform, slot, "/observe", observer=True)
        require(code == 0 and status == 200 and view["slot"] == slot
                and (view["image"], view["minimum"], view["mode"]) ==
                (deployment["image"], deployment["minimum"], deployment["namespace"]),
                "A voter did not prove the selected guest deployment")
        observed = view["groups"]
        require(isinstance(observed, list) and len(observed) == 2
                    and all(isinstance(group, dict) and coverage.matches(group["history"], GROUP_HISTORY)
                        and group["history"].startswith(namespace + "/")
                            and replacement.matches_voters(group["voters"], voters)
                        and type(group["cells"]) is int and group["cells"] == deployment["occupancy"]
                        for group, namespace in zip(observed, ("probe", "sql"), strict=True)),
                "A voter did not prove both occupied RF3 groups")
        observed = [{**group, "voters": voters} for group in observed]
        require(groups is None or observed == groups, "Guest voters reported different group histories")
        groups = observed
    return groups


def owner(platform, slots, history, occupancy, *, previous=None, deadline=None,
          namespace=None, target=None, applied_through=0, commit_after=0):
    if deadline is None:
        deadline = time.monotonic() + OBSERVATION_SECONDS
    path = f"/observe/{namespace}" if namespace is not None else "/observe/lifecycle-owner"
    while time.monotonic() < deadline:
        views = []
        for slot in slots:
            code, status, view = request(platform, slot, path, observer=True, deadline=deadline)
            if code or status != 200:
                break
            require(view["slot"] == slot and view["member"] == slot + 1
                    and type(view["cells"]) is int and 0 <= view["cells"] <= occupancy
                    and view["history"] == history
                    and all(type(view[key]) is int and view[key] > 0 for key in ("term", "applied"))
                    and (namespace is None or (type(view["committed"]) is int
                                              and view["committed"] >= view["applied"])),
                    "A voter reported an unrelated lifecycle authority")
            views.append(view)
        if len(views) == len(slots):
            first = views[0]
            if all((v["history"], v["term"], v["leader"], v["cells"]) ==
                   (first["history"], first["term"], first["leader"], occupancy) for v in views):
                leader = next((v for v in views if v["leader"] == v["member"] and v["ready"]), None)
                if (leader and (previous is None or leader["term"] > previous["term"])
                        and (target is None or leader["slot"] == target)
                        and all(v["applied"] >= applied_through for v in views)
                        and (not commit_after or leader["applied"] >= leader["committed"] > commit_after)):
                    return leader
        time.sleep(0.05)
    raise RunnerError("The original physical storage group did not settle")


def enroll_parked_storage(platform, deployment):
    peer = {"count": 5, "writes": 1}
    require(request(platform, 2, "/peer-cells/one", method="POST", payload={"id": "peer", "delta": 5})
            == (0, 200, peer), "The second storage group did not publish its independent write")
    require(request(platform, 0, "/lifecycle/state") == (0, 200, EMPTY),
            "The lifecycle cell did not enroll with empty fixture state")
    additional = []
    if deployment["occupancy"] == 2:
        for slot, path, delta in [(1, "/cells/two", 7), (2, "/peer-cells/two", 9)]:
            state = {"count": delta, "writes": 1}
            require(request(platform, slot, path, method="POST", payload={"id": "other", "delta": delta})
                    == (0, 200, state), "An additional public guest cell did not commit")
            additional.append((path, state))
    return peer, additional


def kill_parked_owner(platform, processes, record, before, others, *, probe_path="/observe/lifecycle-owner",
                      other_leader=None):
    old = before["slot"]
    with ThreadPoolExecutor(max_workers=1) as pool:
        deadline = time.monotonic() + PUBLIC_REQUEST_SECONDS
        held = pool.submit(request, platform, old, "/lifecycle/hold", method="POST", deadline=deadline)
        while True:
            require(not held.done(), "The original callback returned before its checkpoint was observed")
            result = request(platform, old, "/lifecycle/ready", deadline=deadline)
            if result == (0, 200, True):
                break
            require(result == (0, 200, False), "Could not observe the original held guest")
            time.sleep(0.02)
        require(request(platform, others[0], "/lifecycle/neighbor", method="POST", deadline=deadline)
                == (0, 200, "held"),
                "A new writer did not commit to the same cell while the guest was parked")
        require(not held.done(), "The original callback returned before the owning process was killed")
        code, status, observed = request(platform, old, probe_path, observer=True, deadline=deadline)
        require(code == 0 and status == 200 and observed["ready"] and observed["leader"] == before["member"]
                and observed["term"] == before["term"] and observed["history"] == before["history"],
                "The held callback's group changed owner before SIGKILL")
        if other_leader is not None:
            code, status, peer = request(platform, old, "/observe/sql", observer=True, deadline=deadline)
            require(code == 0 and status == 200 and peer["ready"] and peer["leader"] == peer["member"]
                    and peer["member"] == before["member"]
                    and peer["term"] == other_leader["term"] and peer["history"] == other_leader["history"],
                    "The second storage group changed owner before SIGKILL")
            record["peer_kill_cut"] = peer
        require(not held.done() and time.monotonic() < deadline,
                "The original callback returned or expired before SIGKILL")
        killed = platform.control_voter("kill", old, processes[old]["id"])
        require(killed == {"process": processes[old]["id"], "exit_code": 137},
                "The observed owner did not die by SIGKILL")
        record["kill"] = {**killed, "slot": old, "term": before["term"]}
        exit_code, status, _ = held.result()
        record["held_reply"] = {"transport_exit": exit_code, "status": status}
        require(exit_code in TRANSPORT_LOSS and status is None,
                "The outstanding guest call did not lose its response on process death")
    record["held_transport_exit"] = exit_code
    return observed


def read_parked_storage(platform, slot, peer, additional):
    require(request(platform, slot, "/lifecycle/ready") == (0, 200, False),
            "A successor process inherited an in-memory guest callback")
    final = request(platform, slot, "/lifecycle/state")
    require(final == (0, 200, PARKED), "The successor lost a checkpoint or published a stale guest write")
    require(request(platform, slot, "/peer-cells/one") == (0, 200, peer),
            "The other storage history changed when the callback owner died")
    for path, expected in additional:
        require(request(platform, slot, path) == (0, 200, expected),
                "An additional guest cell changed after owner loss")
    return final[2]


def exercise(platform, processes, record, deployment):
    slots = tuple(range(INITIAL_VOTERS))
    peer, additional = enroll_parked_storage(platform, deployment)
    groups = observe_profiles(platform, slots, deployment)
    record["groups"] = groups
    history = groups[0]["history"]
    occupancy = deployment["occupancy"]
    before = owner(platform, slots, history, occupancy)
    record["original_owner"] = before
    others = tuple(slot for slot in slots if slot != before["slot"])
    observed = kill_parked_owner(platform, processes, record, before, others)
    successor = owner(platform, others, history, occupancy, previous=before,
                      applied_through=observed["applied"])
    final = read_parked_storage(platform, successor["slot"], peer, additional)
    observe_profiles(platform, others, deployment, expected=groups)
    record.update(successor=successor, state=final, peer_state=peer, additional_states=dict(additional))


def named_owners(platform, slots, *, after_term=0, source_slot=None, source_term=0):
    deadline = time.monotonic() + OBSERVATION_SECONDS
    while time.monotonic() < deadline:
        views = []
        for slot in slots:
            code, status, view = request(platform, slot, "/observe/sql-fault/topology",
                                         observer=True, deadline=deadline)
            if code or status != 200:
                break
            generations = view["probe"]["process"], view["sql"]["process"]
            require(view["slot"] == slot and generations[0] == generations[1]
                    and len(generations[0]) == 16 and any(generations[0])
                    and all(type(byte) is int and 0 <= byte <= 255 for byte in generations[0]),
                    "A guest topology sample does not identify its process")
            views.append(view)
        if len(views) != len(slots):
            time.sleep(0.05)
            continue
        require(len({tuple(view["sql"]["process"]) for view in views}) == len(slots),
                "Two guest voters report the same process generation")
        owners = {}
        for group in ("probe", "sql"):
            members = [view[group]["member"] for view in views]
            require(len(set(members)) == len(slots)
                    and all(type(member) is int and member > 0 for member in members),
                    "Two guest voters report the same group member")
            terms = {(view[group]["leader"], view[group]["term"]) for view in views}
            if len(terms) != 1:
                continue
            leader, term = next(iter(terms))
            if term <= (after_term if group == "sql" else source_term):
                continue
            for view in views:
                if view[group]["member"] == leader and view[group]["ready"]:
                    owners[group] = {**view[group], "slot": view["slot"]}
        if len(owners) == 2 and (source_slot is None or owners["probe"]["slot"] == source_slot):
            return owners
        time.sleep(0.05)
    raise RunnerError("The original guest binding owners did not settle")


def named_shutdown_receipt(platform, slot, identity):
    deadline = time.monotonic() + OBSERVATION_SECONDS
    while time.monotonic() < deadline:
        code, status, proof = request(platform, slot, "/observe/named-retry/shutdown-interrupted",
                                      observer=True, deadline=deadline)
        if code or status == 503:
            time.sleep(0.05)
            continue
        require(status == 200 and isinstance(proof, dict)
                and type(proof["checkpoints"]) is int and type(proof["sequence"]) is int
                and proof == {**identity, "code": "Interrupted", "checkpoints": 1},
                "The original guest child has no exact retained interruption")
        return proof
    raise RunnerError("The original guest child did not settle after the retained restart")


def exercise_named_shutdown(platform, processes, record, deployment):
    slots = tuple(range(INITIAL_VOTERS))
    record["ingress_admission"] = exercise_guest_admission(platform, processes[0]["id"], 0)
    require(request(platform, 0, "/named-shutdown/state") == (0, 200, EMPTY),
            "The named shutdown peer must start without a checkpoint")
    code, status, before = request(platform, 1, "/observe/named-retry/before-write", observer=True)
    require(code == 0 and status == 200 and before["source_absent"] is True
            and coverage.matches(before["target_incarnation"], coverage.GROUP_COMPONENT),
            "The named shutdown child needs a fresh source and an enrolled peer")
    require(request(platform, 0, "/cells/one") == (0, 200, {"count": 0, "writes": 0}),
            "The named shutdown source did not enroll")
    code, status, identity = request(platform, 1, "/observe/named-retry/shutdown-identity", observer=True)
    require(code == 0 and status == 200 and isinstance(identity, dict)
            and set(identity) == {"client", "sequence", "source_incarnation", "target_incarnation", "request_sha256"}
            and coverage.matches(identity["client"], coverage.GUEST_SQL_CLIENT)
            and type(identity["sequence"]) is int and identity["sequence"] == 1
            and coverage.matches(identity["source_incarnation"], coverage.GROUP_COMPONENT)
            and identity["target_incarnation"] == before["target_incarnation"]
            and identity["request_sha256"] == NAMED_SHUTDOWN_DIGEST,
            "Could not identify the exact named child before shutdown")
    additional = {}
    if deployment["occupancy"] == 2:
        for slot, path, delta in [(1, "/cells/two", 7), (2, "/peer-cells/two", 9)]:
            expected = {"count": delta, "writes": 1}
            require(request(platform, slot, path, method="POST", payload={"id": "other", "delta": delta})
                    == (0, 200, expected), "An additional public guest cell did not commit")
            additional[path] = expected
    groups = observe_profiles(platform, slots, deployment)
    owners = named_owners(platform, slots)
    target, source = owners["sql"], owners["probe"]
    if source["slot"] == target["slot"]:
        other = (target["slot"] + 1) % INITIAL_VOTERS
        code, status, topology = request(platform, other, "/observe/sql-fault/topology", observer=True)
        require(code == 0 and status == 200 and topology["slot"] == other,
                "Could not identify the other source-group voter")
        require(request(platform, source["slot"], "/observe/sql-fault/transfer", method="POST",
                        observer=True, payload={"target_slot": other, "target_member": topology["probe"]["member"],
                                                "term": source["term"]})[:2] == (0, 202),
                "Could not separate the source and target leaders")
        owners = named_owners(platform, slots, source_slot=other, source_term=source["term"])
        require(owners["sql"] == target, "The original target changed during source transfer")
        source = owners["probe"]
    stopped = target["slot"]
    process = processes[stopped]["id"]
    surviving = tuple(slot for slot in slots if slot != stopped)
    record.update(groups=groups, source_owner=source, target_owner=target, original_child=identity)
    with ThreadPoolExecutor(max_workers=1) as pool:
        deadline = time.monotonic() + PUBLIC_REQUEST_SECONDS
        held = pool.submit(request, platform, stopped, "/named-shutdown/hold", method="POST", deadline=deadline)
        while True:
            require(not held.done(), "The original named child returned before its checkpoint")
            ready = request(platform, stopped, "/lifecycle/ready", deadline=deadline)
            if ready == (0, 200, True):
                break
            require(ready == (0, 200, False), "Could not observe the original parked named child")
            time.sleep(0.02)
        code, status, topology = request(platform, stopped, "/observe/sql-fault/topology",
                                         observer=True, deadline=deadline)
        require(code == 0 and status == 200 and topology["slot"] == stopped
                and {**topology["sql"], "slot": stopped} == target,
                "The original target changed before joined shutdown")
        require(not held.done() and time.monotonic() < deadline,
                "The original named child completed before the joined stop")
        stopped_result = platform.control_voter("stop", stopped, process)
        require(stopped_result == {"process": process, "exit_code": 0}, "The target owner did not join shutdown")
        record["joined_stop"] = {**stopped_result, "slot": stopped}
        exit_code, status, _ = held.result()
        require((exit_code in TRANSPORT_LOSS and status is None) or (exit_code == 0 and status == 500),
                "The parked named request did not end at the owner stop")
        record["held_reply"] = {"transport_exit": exit_code, "status": status}

    successor = named_owners(platform, surviving, after_term=target["term"])["sql"]
    restarted = platform.control_voter("start", stopped, process)
    require(restarted == {"process": process}, "The exact joined target process did not restart")
    record["retained_restart"] = restarted
    observe_profiles(platform, slots, deployment, expected=groups)
    proof = named_shutdown_receipt(platform, stopped, identity)
    code, status, conflict = request(platform, stopped, "/observe/named-retry/shutdown-changed-input", observer=True)
    require((code, status, conflict) == (0, 200, {"code": "CommandConflict"}),
            "The restarted voter did not refuse different input under the original child identity")
    require(request(platform, stopped, "/named-shutdown/state") == (0, 200, {**EMPTY, "checkpoint": "held"}),
            "The retained restart lost the checkpoint or published a stale guest write")
    require(request(platform, stopped, "/named-shutdown/neighbor", method="POST") == (0, 200, "held"),
            "A fresh writer could not enter the recovered target")
    require(request(platform, source["slot"], "/named-shutdown/state") == (0, 200, PARKED),
            "An independent read did not see the checkpoint and fresh write")
    for path, expected in additional.items():
        require(request(platform, successor["slot"], path) == (0, 200, expected),
                "An additional guest history changed during shutdown")
    record.update(successor=successor, interruption=proof, state=PARKED, additional_states=additional)


def verify_named_shutdown_journal(journal, record):
    events = coverage.read_journal(journal)
    stopped = record["joined_stop"]["process"]
    for voter in record["voters"]:
        process = voter["id"]
        lifecycle = [(action, attributes.get("exitCode"), time_ns)
                     for kind, action, subject, attributes, time_ns in events
                     if kind == "container" and subject == process and action in {"start", "die"}]
        expected = [("start", None), ("die", "0")] * (2 if process == stopped else 1)
        require([(action, code) for action, code, _ in lifecycle] == expected,
                "The Docker journal lacks the exact joined stop and retained restart")
        timestamps = [time_ns for _, _, time_ns in lifecycle]
        require(all(type(value) is int and value > 0 for value in timestamps)
                and all(left < right for left, right in zip(timestamps, timestamps[1:])),
                "The Docker journal reordered the retained restart")


def exercise_standby_admission(platform, processes, record, deployment):
    # Enroll through the ordinary guest handlers before the fourth daemon
    # starts. Its capacity admission must leave both RF3 groups untouched.
    slots = tuple(range(INITIAL_VOTERS))
    expected = {}
    for prefix, delta in (("/cells", 5), ("/peer-cells", 9)):
        for offset, name in enumerate(("one", "two")[:deployment["occupancy"]]):
            path = f"{prefix}/{name}"
            state = {"count": delta + offset, "writes": 1}
            require(request(platform, offset, path, method="POST",
                            payload={"id": "standby-baseline", "delta": state["count"]}) == (0, 200, state),
                    "The standby diagnostic did not commit its public guest baseline")
            expected[path] = state
    groups = observe_profiles(platform, slots, deployment)
    admit_empty_standby(platform, processes, record, deployment)
    for path, state in expected.items():
        require(request(platform, slots[-1], path) == (0, 200, state),
                "Standby admission changed committed guest state")
    observe_profiles(platform, slots, deployment, expected=groups)
    record.update(groups=groups, guest_state=expected)


def admit_empty_standby(platform, processes, record, deployment):
    slot = JOINED
    process = processes[slot]["id"]
    before_start_ms = vm_wall_ms(platform)
    admitted = platform.control_voter("start", slot, process)
    require(admitted["process"] == process, "Capacity admission used a different measured standby process")
    code, status, view = request(platform, slot, "/observe", observer=True)
    reserved = platform.voters[slot]["identity"]
    require(code == 0 and status == 200 and isinstance(view, dict) and view["standby"] is True
            and view["slot"] == slot and view["node"] == reserved["node"] and view["groups"] == []
            and coverage.matches(view["process"], coverage.GROUP_COMPONENT)
            and (view["image"], view["minimum"], view["mode"]) ==
            (deployment["image"], deployment["minimum"], "managed"),
            "The admitted standalone guest host is not the reserved empty standby")
    capacity = admitted["capacity"]
    boot = capacity["boot"]
    require(boot["node"] == list(bytes.fromhex(reserved["node"]))
            and boot["disk"] == list(bytes.fromhex(reserved["disk"]))
            and boot["process"] == list(bytes.fromhex(view["process"]))
            and capacity["evidence_reference"] == f"docker:{process}"
            and capacity["used_durable_bytes"] == platform.voters[slot]["used_durable_bytes"],
            "The admission attestation does not bind the measured empty guest boot and disk")

    record["standby_admission"] = {
        "process": process, "view": view, "capacity": capacity,
        "before_start_ms": before_start_ms, "witness_ms": vm_wall_ms(platform),
    }
    return admitted


def group_owner(platform, slots, history, occupancy, **expectations):
    return owner(platform, slots, history, occupancy, namespace=history.split("/", 1)[0], **expectations)


def select_guest_leader(platform, slots, history, occupancy, target):
    deadline = time.monotonic() + OBSERVATION_SECONDS
    current = group_owner(platform, slots, history, occupancy, deadline=deadline)
    if current["slot"] == target:
        return current
    request_body = {"member": target + 1, "term": current["term"],
                    "revision": current["membership_revision"]}
    path = f"/transfer/{history.split('/', 1)[0]}"
    require(request(platform, current["slot"], path, method="POST", observer=True,
                    payload=request_body, deadline=deadline, decode_non_200=True) ==
            (0, 202, {"member": target + 1, "term": current["term"]}),
            "The observed guest leader did not accept its fenced transfer")
    return group_owner(platform, slots, history, occupancy, previous=current,
                       target=target, applied_through=current["committed"], deadline=deadline)


def observe_minority(platform):
    for method in ("GET", "POST"):
        require(request(platform, SURVIVOR, "/lifecycle/admission-ready") == (0, 200, True),
                "The minority's stateless guest ingress is unavailable")
        require(request(platform, SURVIVOR, "/lifecycle/minority", method=method, decode_non_200=True)
                == (0, 503, MINORITY_FAILURE),
                f"The remaining voter did not report an unknown outcome for the public minority {method}")
    return {"GET": MINORITY_FAILURE, "POST": MINORITY_FAILURE}


def exercise_managed_leader(platform, processes, record, deployment):
    peer, additional = enroll_parked_storage(platform, deployment)
    groups = observe_profiles(platform, INITIAL, deployment)
    probe, sql = (group["history"] for group in groups)
    occupancy = deployment["occupancy"]
    baseline = {"count": 0, "writes": 0}
    require(request(platform, SURVIVOR, "/cells/one") == (0, 200, baseline),
            "The original probe counter has unexpected data")
    record.update(groups=groups, peer_state=peer, additional_states=dict(additional), fault_cuts=[])

    def fault(kind, *slots):
        record["fault_cuts"].append({
            "kind": kind, "subjects": [processes[slot]["id"] for slot in slots],
            "witness_ms": vm_wall_ms(platform),
        })

    original = select_guest_leader(platform, INITIAL, probe, occupancy, REMOVED)
    other = select_guest_leader(platform, INITIAL, sql, occupancy, REMOVED)
    record["original_owner"] = original
    cut = kill_parked_owner(platform, processes, record, original, (SURVIVOR, FOLLOWER),
                            probe_path="/observe/probe", other_leader=other)
    fault("leader-killed", REMOVED)

    successors = {}
    for previous in (cut, record["peer_kill_cut"]):
        history = previous["history"]
        successors[history] = group_owner(
            platform, (SURVIVOR, FOLLOWER), history, occupancy, previous=previous,
            applied_through=previous["applied"], commit_after=previous["committed"],
        )
    record["successors"] = successors
    read_parked_storage(platform, successors[probe]["slot"], peer, additional)

    process = processes[FOLLOWER]["id"]
    require(platform.control_voter("kill", FOLLOWER, process) == {"process": process, "exit_code": 137},
            "The second original voter did not stop before the minority requests")
    record["minority"] = observe_minority(platform)
    fault("quorum-refused", FOLLOWER)

    for slot in (REMOVED, FOLLOWER):
        process = processes[slot]["id"]
        require(platform.control_voter("start", slot, process) == {"process": process},
                "The initial cohort restarted a different process")
    record["caught_up"] = {
        history: group_owner(platform, INITIAL, history, occupancy, applied_through=cut["committed"])
        for history, cut in successors.items()
    }
    require(request(platform, FOLLOWER, "/cells/one") == (0, 200, baseline),
            "The minority mutation changed the recovered counter")
    fault("follower-caught-up", FOLLOWER)

    admitted = admit_empty_standby(platform, processes, record, deployment)
    movements = {}
    record["replacements"] = movements
    for history in (probe, sql):
        source = select_guest_leader(platform, INITIAL, history, occupancy, SURVIVOR)
        initial, joined = replacement.replace(platform, history, source=source["slot"],
                                              removed=REMOVED, admitted=admitted)
        movements[history] = {"initial": initial, "joined": joined}
    expected = [{**group, "voters": [slot + 1 for slot in RECOVERED]} for group in groups]
    observe_profiles(platform, RECOVERED, deployment, expected=expected,
                     members=tuple(slot + 1 for slot in RECOVERED))
    fault("voter-replaced", REMOVED, JOINED)

    process = processes[JOINED]["id"]
    require(platform.control_voter("stop", JOINED, process) == {"process": process, "exit_code": 0},
            "The joined standby did not shut down cleanly")
    require(platform.control_voter("start", JOINED, process) == {"process": process},
            "The joined standby did not restart on its retained disk")
    for history, movement in movements.items():
        select_guest_leader(platform, RECOVERED, history, occupancy, JOINED)
        movement["retained"] = replacement.retained_membership(
            platform, history, movement["joined"], RECOVERED, deadline=time.monotonic() + OBSERVATION_SECONDS,
        )
    replacement.grant_standby_origins(platform, (SURVIVOR, FOLLOWER),
                                      deadline=time.monotonic() + OBSERVATION_SECONDS)
    code, status, view = request(platform, JOINED, "/observe", observer=True)
    admitted_view = record["standby_admission"]["view"]
    require(code == 0 and status == 200 and view["slot"] == JOINED and view["standby"] is True
            and view["node"] == admitted_view["node"] and coverage.matches(view["process"], coverage.GROUP_COMPONENT)
            and view["process"] != admitted_view["process"], "The retained standby did not prove a fresh boot")
    record["retained_boot"] = view["process"]
    observe_profiles(platform, RECOVERED, deployment, expected=expected,
                     members=tuple(slot + 1 for slot in RECOVERED))
    fault("retained-restart", JOINED)

    record["state"] = read_parked_storage(platform, JOINED, peer, additional)
    require(request(platform, FOLLOWER, "/cells/one") == (0, 200, baseline),
            "The minority mutation appeared after the retained restart")
    require(request(platform, JOINED, "/peer-cells/one", method="POST", payload={"id": "peer", "delta": 5})
            == (0, 200, peer)
            and request(platform, FOLLOWER, "/peer-cells/one") == (0, 200, peer),
            "The restarted guest did not replay the original peer result with unchanged state")


def four_voter_lifecycles(events, voters, exits):
    require(len(voters) == INITIAL_VOTERS + 1 and len({voter["id"] for voter in voters}) == len(voters),
            "The Docker journal needs four distinct planned processes")
    lifecycles = []
    for slot, voter in enumerate(voters):
        role = "standby" if slot == JOINED else "voter"
        lifecycle = [(action, attributes, timestamp)
                     for kind, action, subject, attributes, timestamp in events
                     if kind == "container" and subject == voter["id"] and action in {"start", "die"}]
        expected = [event for code in exits[slot] for event in (("start", None), ("die", str(code)))]
        require([(action, attrs.get("exitCode")) for action, attrs, _ in lifecycle] == expected
                and all(attrs.get(coverage.SLOT_ROLE_LABEL) == role for _, attrs, _ in lifecycle),
                "The Docker journal lacks the exact standby measurement, start or four joined exits")
        times = [timestamp for _, _, timestamp in lifecycle]
        require(all(type(value) is int and value > 0 for value in times)
                and all(left < right for left, right in zip(times, times[1:])),
                "The Docker journal reordered standby lifecycle events")
        lifecycles.append(times)
    return lifecycles


def verify_standby_journal(journal, record):
    admitted = record["standby_admission"]
    voters = record["voters"]
    lifecycles = four_voter_lifecycles(coverage.read_journal(journal), voters, ((0,), (0,), (0,), (0, 0)))
    require(admitted["process"] == voters[JOINED]["id"], "The journal does not identify the admitted standby")
    _, measured_exit, admitted_start, _ = lifecycles[-1]
    before = admitted["before_start_ms"] * 1_000_000
    witness = admitted["witness_ms"] * 1_000_000
    require(all(measured_exit < times[0] < before for times in lifecycles[:-1])
            and before <= admitted_start < witness + 1_000_000
            and all(times[-1] >= witness for times in lifecycles),
            "The Docker journal does not bracket the admitted start and joined shutdown")


def verify_managed_leader_journal(journal, record):
    voters = record["voters"]
    times = four_voter_lifecycles(coverage.read_journal(journal), voters, ((0,), (137, 0), (137, 0), (0, 0, 0)))
    selected = [voter["id"] for voter in voters]
    for slot in (REMOVED, FOLLOWER):
        verify_journal(journal, selected[slot], restarted=True)
    require(record["kill"]["process"] == selected[REMOVED]
            and record["standby_admission"]["process"] == selected[JOINED],
            "The observed guest cut names another leader or standby")
    cuts = record["fault_cuts"]
    subjects = ((REMOVED,), (FOLLOWER,), (FOLLOWER,), (REMOVED, JOINED), (JOINED,))
    require(tuple(cut["kind"] for cut in cuts) == coverage.LEADER_FAULT_ORDER
            and [cut["subjects"] for cut in cuts] == [[selected[slot] for slot in slots] for slots in subjects],
            "The packaged leader cut changed its fault order or planned processes")
    marks = [cut["witness_ms"] for cut in cuts]
    require(all(type(value) is int and value > 0 for value in marks) and marks == sorted(marks),
            "The guest leader witness times are invalid or out of order")
    _, measured_exit, admitted_start, joined_stop, retained_start, _ = times[JOINED]
    killed, original_start = times[REMOVED][1:3]
    minority, follower_start = times[FOLLOWER][1:3]
    require(all(measured_exit < times[slot][0] < killed for slot in INITIAL)
            and killed < minority < original_start < follower_start < admitted_start < joined_stop < retained_start,
            "The Docker journal reordered the five guest leader cuts")
    admitted = record["standby_admission"]
    windows = (
        (killed, marks[0], minority),
        (minority, marks[1], original_start),
        (follower_start, marks[2], admitted_start),
        (admitted_start, marks[3], joined_stop),
        (retained_start, marks[4], min(row[-1] for row in times)),
    )
    require(all(start // 1_000_000 <= observed <= end // 1_000_000 for start, observed, end in windows)
            and marks[2] <= admitted["before_start_ms"] <= admitted_start // 1_000_000
            and admitted_start // 1_000_000 <= admitted["witness_ms"] <= marks[3],
            "The guest leader witnesses fall outside their Docker lifecycle cuts")


def vm_wall_ms(platform):
    value = platform.lab.run("date +%s%3N", timeout=OWNER_SAMPLE_SECONDS).strip()
    require(re.fullmatch(r"[1-9][0-9]{12}", value) is not None, "Could not read the Docker guest wall clock")
    return int(value)


def alarm_events(platform, *, deadline=None):
    code, status, events = request(platform, ALARM_SINK, "/observe/alarm-events", observer=True, deadline=deadline)
    require(code == 0 and status == 200 and isinstance(events, list), "Could not read the independent alarm sink")
    return events


def alarm_state(platform, slot, name, action="state", *, payload=None, deadline=None):
    method = "GET" if action == "state" else "POST"
    code, status, state = request(platform, slot, f"/alarm-probe/{name}/{action}", method=method,
                                  payload=payload, deadline=deadline)
    require(code == 0 and status == 200 and isinstance(state, dict), f"The public {name} alarm {action} failed")
    return state


def exercise_alarm(platform, processes, record, deployment):
    slots = tuple(range(INITIAL_VOTERS))
    states = {}
    peer_states = {}
    for slot, (name, delta) in enumerate((("one", 5), ("two", 9)), start=1):
        peer = f"/peer-cells/{name}"
        peer_states[peer] = {"count": delta, "writes": 1}
        require(request(platform, slot, peer, method="POST", payload={"id": f"peer-{name}", "delta": delta})
                == (0, 200, peer_states[peer]), "The other guest history did not commit its witness")
        state = alarm_state(platform, slot, name)
        scope = state.get("scope")
        require(isinstance(scope, str) and coverage.matches(scope, ALARM_SCOPE)
                and state == {"name": name, "scope": scope, "attempt": None, "due_ms": None,
                              "alarm_at_ms": None, "fired": [], "completed": None},
                f"The original {name} alarm cell was not empty")
        states[name] = state
    require(states["one"]["scope"] != states["two"]["scope"], "Both alarms resolved to the same cell")
    groups = observe_profiles(platform, slots, deployment)
    record["groups"] = groups
    history = groups[0]["history"]
    occupancy = deployment["occupancy"]
    before = owner(platform, slots, history, occupancy)
    if before["slot"] == ALARM_SINK:
        target = 1
        code, status, _ = request(platform, ALARM_SINK, "/observe/alarm-leader-transfer", method="POST",
                                  observer=True, payload={"target_slot": target, "term": before["term"]})
        require(code == 0 and status == 202, "Could not transfer the original alarm owner off the sink voter")
        previous = before
        before = owner(platform, slots, history, occupancy, previous=previous)
        require(before["slot"] == target, "The intended alarm owner did not take over from the sink voter")
        record["transfer"] = {"from": previous, "to": before}
    old = before["slot"]
    require(old != ALARM_SINK, "The physical fault would kill the independent alarm sink")
    record["original_owner"] = before
    survivors = tuple(slot for slot in slots if slot != old)

    require(alarm_events(platform) == [], "The independent alarm sink was not empty")
    attempts = {name: secrets.token_hex(16) for name in states}
    require(len(set(attempts.values())) == len(states), "The alarm attempts are not distinct")
    arm_deadline = time.monotonic() + ALARM_DELAY_MS / 1_000
    due_ms = vm_wall_ms(platform) + ALARM_DELAY_MS
    armed = {name: {**state, "attempt": attempts[name], "due_ms": due_ms, "alarm_at_ms": due_ms}
             for name, state in states.items()}
    for name, state in armed.items():
        require(alarm_state(platform, ALARM_SINK, name, "arm", payload={"attempt": attempts[name], "due_ms": due_ms},
                            deadline=arm_deadline) == state,
                f"The public {name} alarm did not retain its original occurrence")
    cancelled = {**armed["two"], "alarm_at_ms": None}
    require(alarm_state(platform, ALARM_SINK, "two", "delete", payload={"attempt": attempts["two"]},
                        deadline=arm_deadline) == cancelled,
            "The second alarm did not durably delete its original occurrence")
    alarm = {"due_ms": due_ms, "armed": armed, "deleted": cancelled}
    record["alarm"] = alarm
    require(alarm_events(platform, deadline=arm_deadline) == [], "An alarm callback ran before the owner fault")
    observed = owner(platform, slots, history, occupancy, deadline=arm_deadline)
    require((observed["slot"], observed["term"]) == (old, before["term"]),
            "The original alarm owner changed before SIGKILL")
    alarm["before_kill_ms"] = vm_wall_ms(platform)
    require(alarm["before_kill_ms"] < due_ms and time.monotonic() < arm_deadline,
            "The alarm became due before owner SIGKILL")
    killed = platform.control_voter("kill", old, processes[old]["id"])
    require(killed == {"process": processes[old]["id"], "exit_code": 137},
            "The observed alarm owner did not die by SIGKILL")
    record["kill"] = {**killed, "slot": old, "term": observed["term"]}
    alarm["kill_confirmed_ms"] = vm_wall_ms(platform)
    require(alarm["before_kill_ms"] <= alarm["kill_confirmed_ms"] < due_ms,
            "The original alarm owner stopped after the occurrence became due")

    # From the kill until the callback witness, only the authenticated test
    # observer and the lab's controls are allowed to receive requests.
    successor = owner(platform, survivors, history, occupancy, previous=observed, deadline=arm_deadline)
    alarm["successor_ready_ms"] = vm_wall_ms(platform)
    require(successor["applied"] >= observed["applied"]
            and alarm["kill_confirmed_ms"] <= alarm["successor_ready_ms"] < due_ms,
            "The higher-term successor did not retain the original prefix before the alarm was due")
    record["successor"] = successor
    witness = [{"name": "one", "scope": armed["one"]["scope"], "attempt": attempts["one"],
                "scheduled_ms": due_ms, "slot": successor["slot"]}]
    deadline = time.monotonic() + OBSERVATION_SECONDS
    while True:
        events = alarm_events(platform, deadline=deadline)
        if events:
            require(events == witness and type(events[0]["slot"]) is int,
                    "The sink observed a different, duplicate or cancelled alarm callback")
            break
        time.sleep(0.05)
    alarm["witness_ms"] = vm_wall_ms(platform)
    require(alarm["witness_ms"] >= due_ms, "The committed alarm callback ran before its original due time")
    alarm["witness"] = events[0]
    stable = owner(platform, survivors, history, occupancy, previous=observed, deadline=deadline)
    require((stable["slot"], stable["term"]) == (successor["slot"], successor["term"]),
            "The witnessed callback did not stay with the selected higher-term owner")

    final = {**armed["one"], "alarm_at_ms": None, "fired": [due_ms], "completed": due_ms}
    observer = next(slot for slot in survivors if slot != successor["slot"])
    while True:
        state = alarm_state(platform, observer, "one", deadline=deadline)
        if state == final:
            break
        alarm_time = state.get("alarm_at_ms")
        require((alarm_time is None or type(alarm_time) is int and alarm_time >= due_ms)
                and state == {**final, "alarm_at_ms": alarm_time, "completed": None},
                "Public readback lost the committed callback, changed its identity or repeated its effect")
        time.sleep(0.05)
    require(alarm_state(platform, observer, "two", deadline=deadline) == cancelled,
            "The deleted alarm fired or was reinstalled on the successor")
    for peer, state in peer_states.items():
        require(request(platform, observer, peer, deadline=deadline) == (0, 200, state),
                "The other occupied guest history changed after alarm recovery")
    observe_profiles(platform, survivors, deployment, expected=groups)
    events = alarm_events(platform, deadline=deadline)
    require(events == witness and type(events[0]["slot"]) is int,
            "A duplicate or cancelled alarm callback reached the sink during readback")
    alarm.update(final=final, final_deleted=cancelled, peer_states=peer_states)


def verify_alarm_journal(journal, record, cut):
    events = coverage.read_journal(journal)
    alarm = record["alarm"]
    process = record["kill"]["process"]
    killed_ns = events[cut][4]
    deaths = [(index, attributes.get("exitCode"), timestamp)
              for index, (kind, action, subject, attributes, timestamp) in enumerate(events)
              if (kind, action, subject) == ("container", "die", process)]
    require(len(deaths) == 1, "The Docker journal must record the original alarm owner exiting once")
    index, code, expired_ns = deaths[0]
    require(index > cut and code == "137" and type(killed_ns) is int and type(expired_ns) is int
            and alarm["before_kill_ms"] * 1_000_000 <= killed_ns <= expired_ns
            < (alarm["kill_confirmed_ms"] + 1) * 1_000_000 <= alarm["due_ms"] * 1_000_000,
            "The Docker journal did not record the original alarm owner SIGKILL and exit before its due time")
    for slot, voter in enumerate(record["voters"]):
        lifecycle = [(action, attributes.get("exitCode"), timestamp)
                     for kind, action, subject, attributes, timestamp in events
                     if kind == "container" and subject == voter["id"] and action in {"start", "die"}]
        expected_code = "137" if slot == record["kill"]["slot"] else "0"
        require([(action, code) for action, code, _ in lifecycle] == [("start", None), ("die", expected_code)]
                and type(lifecycle[0][2]) is int and type(lifecycle[1][2]) is int
                and 0 < lifecycle[0][2] < killed_ns
                and (voter["id"] == process or lifecycle[1][2] >= alarm["witness_ms"] * 1_000_000),
                "A guest alarm voter restarted, exited before the witness or failed to join shutdown")
    alarm["docker_kill_ns"] = killed_ns
    alarm["docker_exit_ns"] = expired_ns


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime", choices=GUEST_FEATURES, default="CPython")
    parser.add_argument("--image-storage", choices=("materialized", "extents"), default=DEPLOYMENT["image"])
    parser.add_argument("--minimum", choices=("quorum", "s3"), default=DEPLOYMENT["minimum"])
    parser.add_argument("--namespace", choices=("managed", "unmanaged"))
    parser.add_argument("--occupancy", type=int, choices=(1, 2))
    cases = parser.add_mutually_exclusive_group()
    cases.add_argument("--alarm-leader", action="store_true",
                       help="prove the packaged alarm occurrence after independent leader loss")
    cases.add_argument("--named-shutdown", action="store_true",
                       help="prove a parked named Fetch interruption across joined stop and retained restart")
    cases.add_argument("--standby-admission", action="store_true",
                       help="prove admission and joined shutdown of a fourth managed guest host")
    cases.add_argument("--managed-leader", action="store_true",
                       help="exercise the five guest leader faults and retained restart on managed RF3")
    for flag in ("image", "colima-profile"):
        parser.add_argument(f"--{flag}", required=True)
    for flag in ("colima-home", "report", "private"):
        parser.add_argument(f"--{flag}", type=Path, required=True)
    args = parser.parse_args()
    scenario = next((case for enabled, case in (
        (args.alarm_leader, "alarm-leader"), (args.named_shutdown, "named-shutdown"),
        (args.standby_admission, "standby-admission"), (args.managed_leader, "managed-leader"),
    ) if enabled), "owner")
    base, execute = {
        "alarm-leader": (ALARM_DEPLOYMENT, exercise_alarm),
        "named-shutdown": (NAMED_SHUTDOWN_DEPLOYMENT, exercise_named_shutdown),
        "standby-admission": (STANDBY_DEPLOYMENT, exercise_standby_admission),
        "managed-leader": (STANDBY_DEPLOYMENT, exercise_managed_leader),
        "owner": (DEPLOYMENT, exercise),
    }[scenario]
    occupancy = args.occupancy if args.occupancy is not None else base["occupancy"]
    namespace = args.namespace or base["namespace"]
    if args.alarm_leader and (namespace, args.image_storage, args.minimum, occupancy) != (
            "unmanaged", "materialized", "quorum", 2):
        parser.error("--alarm-leader requires unmanaged materialized Quorum with two cells per group")
    four_voters = args.standby_admission or args.managed_leader
    if four_voters and namespace != "managed":
        parser.error(f"--{scenario} requires a managed namespace")
    slots = INITIAL_VOTERS + int(four_voters)
    runtime = args.runtime
    feature = GUEST_FEATURES[runtime]
    report, private = args.report.resolve(), args.private.resolve()
    require(not private.is_relative_to(report) and not report.is_relative_to(private),
            "Keep the private root and report separate")
    revision, dirty = source_revision()
    require(not dirty, "The packaged guest diagnostic requires committed source")
    manifest = source_manifest(revision=revision)
    driver = "tools/multi-raft/primitive_guest_lifecycle_probe.py"
    require(manifest.get(driver) == hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            "The diagnostic is outside the image's committed source inventory")
    lab = Colima(args.colima_profile, args.colima_home)
    binaries = preflight(lab, args.image, revision, manifest, voter_slots=slots, feature=feature,
                         runtime=runtime, guest_storage_retry=True, sql_child_reply=args.named_shutdown)
    report.mkdir(mode=0o700, parents=True, exist_ok=False)
    package, package_files = stage_verified_guest(lab, args.image, report, revision, manifest, runtime)
    guest = allocate_guest_run(lab)
    if four_voters:
        stage_image(lab, args.image, report, f"{guest}/report", binaries,
                    feature=feature, application=package["sha256"], runtime=runtime,
                    guest_storage_retry=True)
    ident = f"{runtime.lower()}-{scenario}-{secrets.token_hex(6)}"
    deployment = {**base, "feature": feature, "image": args.image_storage, "minimum": args.minimum,
                  "namespace": namespace, "occupancy": occupancy}
    platform = Docker(lab, args.image, guest, private / ident, namespace, deployment, ident,
                      package_files=package_files, runtime=runtime)
    record = {"scope": "diagnostic", "source_revision": revision, "image": args.image, "runtime": runtime,
              "binaries": binaries, "application": package, "run": ident, "configuration": deployment, "status": "failed"}
    if scenario != "owner":
        record["case"] = scenario
    try:
        processes, _, rustfs = platform.deploy(slots, binaries["voter"], ident)
        record.update(voters=processes, rustfs=rustfs)
        execute(platform, processes, record, deployment)
        record["status"] = "passed"
    except (RunnerError, OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
        record["failure"] = redact(str(error), platform.secret_values())
    finally:
        try:
            record["voter_exits"] = platform.stop()
            if platform.journal_path.is_file():
                journal = platform.journal_path.read_bytes()
                (report / "journal.jsonl").write_bytes(journal)
                record["journal_sha256"] = hashlib.sha256(journal).hexdigest()
                if "kill" in record and not args.managed_leader:
                    cut = verify_journal(journal, record["kill"]["process"])
                    if args.alarm_leader and record["status"] == "passed":
                        verify_alarm_journal(journal, record, cut)
                if args.named_shutdown and record["status"] == "passed":
                    verify_named_shutdown_journal(journal, record)
                if args.standby_admission and record["status"] == "passed":
                    verify_standby_journal(journal, record)
                if args.managed_leader and record["status"] == "passed":
                    verify_managed_leader_journal(journal, record)
            else:
                require(not {"kill", "joined_stop", "standby_admission"} & record.keys(),
                        "The voter fault journal is missing")
            if record["status"] == "passed":
                killed = None if args.managed_leader else record.get("kill", {}).get("slot")
                require(record["voter_exits"] == {slot: 137 if slot == killed else 0
                                                 for slot in range(slots)},
                        "The live voters did not shut down cleanly")
        except (RunnerError, OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
            record["status"] = "failed"
            record["cleanup_failure"] = redact(str(error), platform.secret_values())
        record_name = {
            "alarm-leader": "guest-alarm-leader-probe.json",
            "named-shutdown": "guest-named-shutdown-probe.json",
            "standby-admission": "guest-standby-admission-probe.json",
            "managed-leader": "guest-managed-leader-probe.json",
            "owner": "guest-lifecycle-probe.json",
        }[scenario]
        (report / record_name).write_text(json.dumps(record, indent=2) + "\n")
    return 0 if record["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
