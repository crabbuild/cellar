#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Packaged guest checkpoints and alarms across independent voter loss."""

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
from primitive_docker import GUEST_FEATURES, Colima, Docker, allocate_guest_run, preflight
from primitive_lab import INITIAL_VOTERS, RunnerError, redact, require
from primitive_port_probe import verify_journal
from primitive_runner import source_manifest, source_revision, stage_verified_guest


DEPLOYMENT = {"target": "sql", "image": "materialized", "minimum": "quorum",
              "namespace": "unmanaged", "occupancy": 1, "guest_storage_retry": True}
ALARM_DEPLOYMENT = {**DEPLOYMENT, "occupancy": 2, "guest_alarm_probe": True}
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


def request(platform, slot, path, *, method="GET", observer=False, payload=None, deadline=None):
    port = "ingress" if observer else "public"
    url = f"http://{platform.address(slot, port)}{path}"
    timeout = OWNER_SAMPLE_SECONDS if observer else PUBLIC_REQUEST_SECONDS
    if deadline is not None:
        timeout = min(timeout, int((deadline - time.monotonic()) * 1000) / 1000)
        require(timeout > 0, "The lifecycle request budget expired")
    command = (f"curl --silent --show-error --max-time {timeout:.3f} --request {method} "
               f"--write-out '\n%{{http_code}}' {shlex.quote(url)}")
    if payload is not None:
        command += f" --header 'content-type: application/json' --data-binary {shlex.quote(json.dumps(payload))}"
    if observer:
        command += (f" --config - <<'END_CONFIG'\n"
                    f'header = "Authorization: Bearer {platform.secrets["token"]}"\nEND_CONFIG\n')
    code, out, _ = platform.lab.guest(command, timeout=timeout + 2)
    if code:
        return code, None, None
    body, status = out.rsplit(b"\n", 1)
    return code, int(status), json.loads(body) if status == b"200" else None


def observe_profiles(platform, slots, deployment, *, expected=None):
    groups = expected
    for slot in slots:
        code, status, view = request(platform, slot, "/observe", observer=True)
        require(code == 0 and status == 200 and view["slot"] == slot
                and (view["image"], view["minimum"], view["mode"]) ==
                (deployment["image"], deployment["minimum"], deployment["namespace"]),
                "A voter did not prove the selected guest deployment")
        observed = view["groups"]
        require(isinstance(observed, list) and len(observed) == 2
                and all(coverage.matches(group["history"], GROUP_HISTORY)
                        and group["history"].startswith(namespace + "/")
                        and group["voters"] == [1, 2, 3]
                        and type(group["cells"]) is int and group["cells"] == deployment["occupancy"]
                        for group, namespace in zip(observed, ("probe", "sql"), strict=True)),
                "A voter did not prove both occupied RF3 groups")
        require(groups is None or observed == groups, "Guest voters reported different group histories")
        groups = observed
    return groups


def owner(platform, slots, history, occupancy, *, previous=None, deadline=None):
    if deadline is None:
        deadline = time.monotonic() + OBSERVATION_SECONDS
    while time.monotonic() < deadline:
        views = []
        for slot in slots:
            code, status, view = request(platform, slot, "/observe/lifecycle-owner", observer=True, deadline=deadline)
            if code or status != 200:
                break
            require(view["slot"] == slot and view["member"] == slot + 1
                    and type(view["cells"]) is int and 0 <= view["cells"] <= occupancy
                    and view["history"] == history
                    and view["term"] > 0 and view["applied"] > 0,
                    "A voter reported an unrelated lifecycle authority")
            views.append(view)
        if len(views) == len(slots):
            first = views[0]
            if all((v["history"], v["term"], v["leader"], v["cells"]) ==
                   (first["history"], first["term"], first["leader"], occupancy) for v in views):
                leader = next((v for v in views if v["leader"] == v["member"] and v["ready"]), None)
                if leader and (previous is None or leader["term"] > previous["term"]):
                    return leader
        time.sleep(0.05)
    raise RunnerError("The original physical storage group did not settle")


def exercise(platform, processes, record, deployment):
    slots = tuple(range(INITIAL_VOTERS))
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
    groups = observe_profiles(platform, slots, deployment)
    record["groups"] = groups
    history = groups[0]["history"]
    occupancy = deployment["occupancy"]
    before = owner(platform, slots, history, occupancy)
    record["original_owner"] = before
    old = before["slot"]
    others = tuple(slot for slot in slots if slot != old)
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
        code, status, observed = request(platform, old, "/observe/lifecycle-owner", observer=True, deadline=deadline)
        require(code == 0 and status == 200 and observed["ready"] and observed["leader"] == before["member"]
                and observed["term"] == before["term"] and observed["history"] == before["history"],
                "The held callback's group changed owner before SIGKILL")
        require(not held.done() and time.monotonic() < deadline,
                "The original callback returned or expired before SIGKILL")
        killed = platform.control_voter("kill", old, processes[old]["id"])
        require(killed == {"process": processes[old]["id"], "exit_code": 137},
                "The observed owner did not die by SIGKILL")
        record["kill"] = {**killed, "slot": old, "term": before["term"]}
        exit_code, status, _ = held.result()
        require(exit_code in TRANSPORT_LOSS and status is None,
                "The outstanding guest call did not lose its response on process death")
    successor = owner(platform, others, history, occupancy, previous=before)
    require(successor["applied"] >= observed["applied"], "The successor lost the original applied prefix")
    require(request(platform, successor["slot"], "/lifecycle/ready") == (0, 200, False),
            "A successor process inherited an in-memory guest callback")
    final = request(platform, successor["slot"], "/lifecycle/state")
    require(final == (0, 200, PARKED), "The successor lost a checkpoint or published a stale guest write")
    require(request(platform, successor["slot"], "/peer-cells/one") == (0, 200, peer),
            "The other storage history changed when the callback owner died")
    for path, expected in additional:
        require(request(platform, successor["slot"], path) == (0, 200, expected),
                "An additional guest cell changed after owner loss")
    observe_profiles(platform, others, deployment, expected=groups)
    record.update(successor=successor, held_transport_exit=exit_code,
                  state=final[2], peer_state=peer, additional_states=dict(additional))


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
    parser.add_argument("--namespace", choices=("managed", "unmanaged"), default=DEPLOYMENT["namespace"])
    parser.add_argument("--occupancy", type=int, choices=(1, 2))
    parser.add_argument("--alarm-leader", action="store_true",
                        help="prove the packaged alarm occurrence after independent leader loss")
    for flag in ("image", "colima-profile"):
        parser.add_argument(f"--{flag}", required=True)
    for flag in ("colima-home", "report", "private"):
        parser.add_argument(f"--{flag}", type=Path, required=True)
    args = parser.parse_args()
    base = ALARM_DEPLOYMENT if args.alarm_leader else DEPLOYMENT
    occupancy = args.occupancy if args.occupancy is not None else base["occupancy"]
    if args.alarm_leader and (args.namespace, args.image_storage, args.minimum, occupancy) != (
            "unmanaged", "materialized", "quorum", 2):
        parser.error("--alarm-leader requires unmanaged materialized Quorum with two cells per group")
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
    binaries = preflight(lab, args.image, revision, manifest, feature=feature,
                         runtime=runtime, guest_storage_retry=True)
    report.mkdir(mode=0o700, parents=True, exist_ok=False)
    package, package_files = stage_verified_guest(lab, args.image, report, revision, manifest, runtime)
    guest = allocate_guest_run(lab)
    ident = runtime.lower() + ("-alarm-" if args.alarm_leader else "-owner-") + secrets.token_hex(6)
    deployment = {**base, "feature": feature, "image": args.image_storage, "minimum": args.minimum,
                  "namespace": args.namespace, "occupancy": occupancy}
    platform = Docker(lab, args.image, guest, private / ident, args.namespace, deployment, ident,
                      package_files=package_files, runtime=runtime)
    record = {"scope": "diagnostic", "source_revision": revision, "image": args.image, "runtime": runtime,
              "binaries": binaries, "application": package, "run": ident, "configuration": deployment, "status": "failed"}
    if args.alarm_leader:
        record["case"] = "alarm-leader"
    try:
        processes, _, rustfs = platform.deploy(INITIAL_VOTERS, binaries["voter"], ident)
        record.update(voters=processes, rustfs=rustfs)
        (exercise_alarm if args.alarm_leader else exercise)(platform, processes, record, deployment)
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
                if "kill" in record:
                    cut = verify_journal(journal, record["kill"]["process"])
                    if args.alarm_leader and record["status"] == "passed":
                        verify_alarm_journal(journal, record, cut)
            else:
                require("kill" not in record, "The owner-loss journal is missing")
            if record["status"] == "passed":
                require(record["voter_exits"] == {slot: 137 if slot == record["kill"]["slot"] else 0
                                                 for slot in range(INITIAL_VOTERS)},
                        "The surviving voters did not shut down cleanly")
        except (RunnerError, OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
            record["status"] = "failed"
            record["cleanup_failure"] = redact(str(error), platform.secret_values())
        record_name = "guest-alarm-leader-probe.json" if args.alarm_leader else "guest-lifecycle-probe.json"
        (report / record_name).write_text(json.dumps(record, indent=2) + "\n")
    return 0 if record["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
