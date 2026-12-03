#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""A packaged guest checkpoint across independent voter loss."""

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
EMPTY = {"checkpoint": None, "neighbor": None, "forbidden_present": False}
PARKED = {"checkpoint": "held", "neighbor": "published", "forbidden_present": False}
GROUP_HISTORY = re.compile(r"probe/[0-9a-f]{32}/[0-9a-f]{32}")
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


def owner(platform, slots, *, previous=None):
    deadline = time.monotonic() + OBSERVATION_SECONDS
    while time.monotonic() < deadline:
        views = []
        for slot in slots:
            code, status, view = request(platform, slot, "/observe/lifecycle-owner", observer=True, deadline=deadline)
            if code or status != 200:
                break
            require(view["slot"] == slot and view["member"] == slot + 1 and view["cells"] in (0, 1)
                    and coverage.matches(view["history"], GROUP_HISTORY)
                    and view["term"] > 0 and view["applied"] > 0,
                    "A voter reported an unrelated lifecycle authority")
            views.append(view)
        if len(views) == len(slots):
            first = views[0]
            if all((v["history"], v["term"], v["leader"], v["cells"]) ==
                   (first["history"], first["term"], first["leader"], 1) for v in views):
                leader = next((v for v in views if v["leader"] == v["member"] and v["ready"]), None)
                if leader and (previous is None or (leader["term"] > previous["term"]
                                and leader["history"] == previous["history"])):
                    return leader
        time.sleep(0.05)
    raise RunnerError("The original physical storage group did not settle")


def exercise(platform, processes, record):
    slots = tuple(range(INITIAL_VOTERS))
    peer = {"count": 5, "writes": 1}
    require(request(platform, 2, "/peer-cells/one", method="POST", payload={"id": "peer", "delta": 5})
            == (0, 200, peer), "The second storage group did not publish its independent write")
    require(request(platform, 0, "/lifecycle/state") == (0, 200, EMPTY),
            "The lifecycle cell did not enroll with empty fixture state")
    before = owner(platform, slots)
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
    successor = owner(platform, others, previous=before)
    require(successor["applied"] >= observed["applied"], "The successor lost the original applied prefix")
    require(request(platform, successor["slot"], "/lifecycle/ready") == (0, 200, False),
            "A successor process inherited an in-memory guest callback")
    final = request(platform, successor["slot"], "/lifecycle/state")
    require(final == (0, 200, PARKED), "The successor lost a checkpoint or published a stale guest write")
    require(request(platform, successor["slot"], "/peer-cells/one") == (0, 200, peer),
            "The other storage history changed when the callback owner died")
    record.update(successor=successor, held_transport_exit=exit_code,
                  state=final[2], peer_state=peer)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime", choices=GUEST_FEATURES, default="CPython")
    for flag in ("image", "colima-profile"):
        parser.add_argument(f"--{flag}", required=True)
    for flag in ("colima-home", "report", "private"):
        parser.add_argument(f"--{flag}", type=Path, required=True)
    args = parser.parse_args()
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
    ident = runtime.lower() + "-owner-" + secrets.token_hex(6)
    deployment = {**DEPLOYMENT, "feature": feature}
    platform = Docker(lab, args.image, guest, private / ident, "unmanaged", deployment, ident,
                      package_files=package_files, runtime=runtime)
    record = {"scope": "diagnostic", "source_revision": revision, "image": args.image, "runtime": runtime,
              "binaries": binaries, "application": package, "run": ident, "status": "failed"}
    try:
        processes, _, rustfs = platform.deploy(INITIAL_VOTERS, binaries["voter"], ident)
        record.update(voters=processes, rustfs=rustfs)
        exercise(platform, processes, record)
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
                    verify_journal(journal, record["kill"]["process"])
            else:
                require("kill" not in record, "The owner-loss journal is missing")
            if record["status"] == "passed":
                require(record["voter_exits"] == {slot: 137 if slot == record["kill"]["slot"] else 0
                                                 for slot in range(INITIAL_VOTERS)},
                        "The surviving voters did not shut down cleanly")
        except (RunnerError, OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
            record["status"] = "failed"
            record["cleanup_failure"] = redact(str(error), platform.secret_values())
        (report / "guest-lifecycle-probe.json").write_text(json.dumps(record, indent=2) + "\n")
    return 0 if record["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
