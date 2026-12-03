#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""One diagnostic: public Docker Port fetches around an RF3 leader SIGKILL.

Use a dedicated, available Colima lab and committed source. The voter and
controller images must both carry that revision and its source inventory.
"""

import argparse
import hashlib
import json
from pathlib import Path
import re
import secrets
import shlex
import subprocess
import sys
import time

from primitive_coverage import JOURNAL_RULES, SIGKILL, journal_match, read_journal
from primitive_docker import Colima, Docker, ROLE, allocate_guest_run, preflight, stage_image
from primitive_lab import INITIAL_VOTERS, RunnerError, redact, require
from primitive_runner import source_manifest, source_revision

IMAGE = re.compile(r"sha256:[0-9a-f]{64}")
RESOURCE = re.compile(r"[0-9a-f]{64}")
CONTROLLER_BINARY = "/usr/local/bin/cellar-primitive-port-controller"
CONTROLLER_MANIFEST = "/usr/local/bin/port-controller-source.sha256"
ENGINE_SOCKET = "/var/run/docker.sock"
OWNER_LABEL = "cellar.execution.owner"
LISTENER = ("nc", "-lk", "-p", "8080", "-e", "/bin/sh", "/workspace/container-port-http")
CONTROLLER_PORT = 7801
SDK_TIMEOUT_MS = 5000
OBSERVE_SECONDS = 90
DEPLOYMENT = {"feature": "native", "target": "sql", "image": "materialized",
              "minimum": "quorum", "namespace": "unmanaged", "occupancy": 1}


def immutable_image(lab, image):
    require(IMAGE.fullmatch(image) is not None, "Name each image by its immutable ID")
    require(lab.docker("image", "inspect", "--format", "{{.Id}}", image) == image,
            "The lab image differs from the pinned identity")


def controller_digest(lab, image, revision, manifest):
    immutable_image(lab, image)
    require(lab.docker("image", "inspect", "--format",
                       '{{index .Config.Labels "org.opencontainers.image.revision"}}', image) == revision,
            "The port controller image was built from another revision")
    isolated = ("run", "--rm", "--network", "none", "--entrypoint")
    embedded = dict(reversed(line.split("  ", 1)) for line in lab.docker(
        *isolated, "cat", image, CONTROLLER_MANIFEST).splitlines())
    require(embedded == manifest, "The port controller image source inventory differs")
    digest = lab.docker(*isolated, "sha256sum", image, CONTROLLER_BINARY).split()[0]
    require(RESOURCE.fullmatch(digest) is not None, "Invalid port controller executable digest")
    return digest


class PortLab(Docker):
    """Attach the independent controller before the inherited voter provision."""

    def __init__(self, lab, voter_image, controller_image, scaffold_image, guest, private, ident):
        super().__init__(lab, voter_image, guest, private, DEPLOYMENT["namespace"], DEPLOYMENT, ident)
        self.controller_image = controller_image
        self.scaffold_image = scaffold_image
        self.provider_owner = secrets.token_hex(16)
        self.client = secrets.token_hex(16)
        self.command_sequence = 0

    def configure(self, slots, store):
        require(slots == INITIAL_VOTERS, "The port diagnostic needs exactly three voters")
        super().configure(slots, store)
        directory = self.root + "/port-controller"
        address = f"{self.prefix}.3"
        options = {"format": 1, "listen": f"{address}:{CONTROLLER_PORT}", "socket": ENGINE_SOCKET,
                   "image": self.scaffold_image, "owner": self.provider_owner, "state_dir": "/data/state"}
        self.lab.push(directory, {"controller.json": (json.dumps(options).encode(), 0o600)})
        engine_group = self.lab.run(f"stat -c %g -- {ENGINE_SOCKET}", timeout=15).strip()
        require(engine_group.isdecimal(), "The guest Engine socket group is invalid")
        self.containers["port-controller"] = self.lab.docker(
            "create", "--name", f"cprim-{self.ident}-port-controller", *self.labels,
            "--label", f"{ROLE}=port-controller", "--network", f"name={self.network_name},ip={address}",
            "--restart", "no", "--user", self.user, "--group-add", engine_group,
            "--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
            "--mount", f"type=bind,src={ENGINE_SOCKET},dst={ENGINE_SOCKET}",
            "--mount", f"type=bind,src={directory},dst=/data", self.controller_image, "/data/controller.json",
            timeout=60)
        self.lab.docker("start", self.containers["port-controller"], timeout=30)
        manifests = directory + "/state/clients"
        deadline = time.monotonic() + 35
        while True:
            code, _, _ = self.lab.guest(f"test -d {shlex.quote(manifests)}", timeout=5)
            if code == 0:
                break
            require(time.monotonic() < deadline, "The port controller did not publish client manifests")
            require(self.lab.docker("inspect", "--format", "{{.State.Running}}",
                                    self.containers["port-controller"], timeout=5) == "true",
                    "The port controller exited before publishing client manifests")
            time.sleep(0.1)

        for voter in self.voters:
            disk, slot = voter["disk"], voter["slot"]
            manifest = f"{disk}/container-controller.json"
            config = json.loads(self.lab.run(f"cat {shlex.quote(disk + '/config.json')}", timeout=10))
            # Copy the slot credential in the guest. Never pull its private key into the report.
            self.lab.run(f"install -m 600 -- {shlex.quote(f'{manifests}/slot-{slot}.json')} "
                         f"{shlex.quote(manifest)}", timeout=10)
            config["container_controller"] = manifest
            self.lab.push(disk, {"config.json": (json.dumps(config).encode(), 0o600)})

    def request(self, slot, path, timeout, *, body=None, headers=None):
        verb = ("--data-binary " + shlex.quote(json.dumps(body))) if body is not None else ""
        if path == "/enroll/p0":
            verb = "--request POST"
        request_headers = {"authorization": f"Bearer {self.secrets['token']}", **(headers or {})}
        if body is not None:
            request_headers["content-type"] = "application/json"
        config = "".join(f'header = "{key}: {value}"\n' for key, value in request_headers.items())
        url = f"http://{self.address(slot, 'ingress')}{path}"
        command = (f"curl --silent --show-error --max-time {timeout:.3f} --write-out '\\n%{{http_code}}' "
                   f"{verb} --config - {shlex.quote(url)} <<'END_HEADERS'\n{config}END_HEADERS\n")
        value = self.lab.run(command, timeout=timeout + 2).rstrip("\n")
        text, status = value.rsplit("\n", 1)
        return int(status), json.loads(text)

    def action(self, slot, operation):
        self.command_sequence += 1
        expiry = int(self.lab.run("date +%s%3N", timeout=5)) + 60_000
        status, body = self.request(slot, "/sdk/p0/container-port", 10, body=operation, headers={
            "x-command-id": f"{self.client}:{self.command_sequence}",
            "x-command-timeout-ms": str(SDK_TIMEOUT_MS),
            "x-retry-until-ms": str(expiry),
        })
        require(status == 200 and body.get("durability") == "quorum"
                and type(body.get("sequence")) is int,
                f"Public container {operation} did not return a quorum receipt: {status} {body}")
        result = body.get("result", {}).get("ok")
        require(isinstance(result, dict), f"Public container {operation} did not return an outcome")
        return {"sequence": body["sequence"], **result}

    def process_state(self, process):
        output = self.lab.docker("inspect", "--format", "{{json .State}}", process, timeout=15)
        value = json.loads(output)
        return {"pid": value["Pid"], "running": value["Running"], "exit_code": value["ExitCode"]}

    def listener(self, resource):
        require(RESOURCE.fullmatch(resource) is not None, "Invalid provider Engine resource")
        meta = self.lab.docker("inspect", "--format",
                               '{{.Id}} {{.Image}} {{.State.Running}} {{index .Config.Labels "cellar.execution.owner"}}',
                               resource, timeout=15).split()
        require(meta == [resource, self.scaffold_image, "true", self.provider_owner],
                "The Engine resource is not the running owned scaffold")
        pid = listener_pid(self.lab.docker("top", resource, "-eo", "pid,args", timeout=15))
        stat = self.lab.run(f"cat /proc/{pid}/stat", timeout=10).strip()
        return {"resource": resource, "pid": pid, "start_ticks": listener_start(stat, pid)}

    def clean_provider(self):
        owned = self.lab.docker("ps", "--all", "--quiet", "--filter",
                                f"label={OWNER_LABEL}={self.provider_owner}", timeout=15)
        require(not owned, "A Docker application survived public Destroy")

    def stop(self):
        controller = self.containers.get("port-controller")
        error = None
        if controller is not None:
            try:
                self.lab.docker("stop", "--time", "60", controller, timeout=75)
                state = self.process_state(controller)
                require(state == {"pid": 0, "running": False, "exit_code": 0},
                        f"Port controller shutdown did not join: {state}")
            except (RunnerError, OSError, subprocess.SubprocessError) as failure:
                error = self.control_error(failure)
        report = super().stop()
        if error is not None:
            report.setdefault("teardown", []).append(error)
        return report


def listener_pid(output):
    pids = []
    for row in output.splitlines()[1:]:
        fields = row.split()
        if fields and tuple(fields[1:]) == LISTENER and fields[0].isdecimal() and int(fields[0]) > 0:
            pids.append(int(fields[0]))
    require(len(pids) == 1, "Docker must report exactly one owned HTTP listener")
    return pids[0]


def listener_start(stat, pid):
    # Linux field 2 is the parenthesized process name and may contain spaces.
    prefix, separator, remainder = stat.rpartition(") ")
    fields = remainder.split()
    require(separator and prefix.startswith(f"{pid} (") and len(fields) >= 20
            and fields[19].isdecimal() and int(fields[19]) > 0, "Invalid listener process start time")
    return int(fields[19])


def agreed_leader(views, *, previous=None):
    """Return the slot of the leader only if every observed voter agrees."""
    if not views:
        return None
    group = next(iter(views.values()))
    term, member = group.get("term"), group.get("leader")
    if type(term) is not int or term <= 0 or type(member) is not int or member - 1 not in views:
        return None
    key = ("namespace", "group", "incarnation", "membership_revision")
    history = tuple(group.get(name) for name in key)
    if history[0] != "probe" or not all(history):
        return None
    for slot, replica in views.items():
        if (replica.get("member") != slot + 1 or replica.get("term") != term
                or replica.get("leader") != member or tuple(replica.get(name) for name in key) != history):
            return None
    leader = views[member - 1]
    if not leader.get("ready"):
        return None
    if previous is not None and (term <= previous["term"]
                                 or tuple(previous[name] for name in key) != history
                                 or leader["committed"] <= previous["committed"]):
        return None
    return member - 1


def settled(lab, slots, *, previous=None):
    deadline = time.monotonic() + OBSERVE_SECONDS
    while time.monotonic() < deadline:
        views = {}
        for slot in slots:
            left = deadline - time.monotonic()
            if left <= 0:
                break
            try:
                status, observation = lab.request(slot, "/observe/probe", min(5, left))
            except (RunnerError, subprocess.TimeoutExpired):
                break
            if status != 200:
                break
            views[slot] = observation
        if len(views) == len(slots):
            leader = agreed_leader(views, previous=previous)
            if leader is not None:
                return leader, views
        time.sleep(0.2)
    raise RunnerError("The independent Probe voters did not agree on a ready leader")


def verify_fetches(before, after, before_listener, after_listener):
    require(type(before["generation"]) is int and before["generation"] > 0 and before["hits"] == 1,
            "The original public fetch must have one hit on a confirmed generation")
    require(after["hits"] == 2 and after["sequence"] > before["sequence"],
            "The successor fetch must produce a newer receipt and exactly two total hits")
    require((after["resource"], after["generation"]) == (before["resource"], before["generation"])
            and before_listener == after_listener,
            "The successor fetch changed the Docker resource, generation, or listener PID")


def exercise(lab, processes, record):
    slots = list(range(INITIAL_VOTERS))
    controller = lab.containers["port-controller"]
    controller_state = lab.process_state(controller)
    voters = [lab.process_state(process["id"]) for process in processes]
    identities = [controller_state, *voters]
    require(all(value["running"] and value["pid"] > 0 for value in identities)
            and len({value["pid"] for value in identities}) == INITIAL_VOTERS + 1,
            "The controller and voters must have distinct live Linux processes")
    record["controller"] = {"id": controller, **controller_state}
    record["voter_pids"] = [value["pid"] for value in voters]
    leader, _ = settled(lab, slots)
    status, enrolled = lab.request(leader, "/enroll/p0", 10, headers={
        "x-creation-id": secrets.token_hex(16), "x-command-timeout-ms": str(SDK_TIMEOUT_MS),
    })
    require(status == 200 and enrolled == {"enrolled": "p0"}, "The public probe cell did not enroll")
    require(lab.action(leader, "start").get("started") is True, "The public port listener did not start")
    leader, initial = settled(lab, slots)

    original = lab.action(leader, "fetch")
    require(type(original["generation"]) is int and original["generation"] > 0 and original["hits"] == 1,
            "The initial public fetch must have one hit on a confirmed generation")
    first = lab.listener(original["resource"])
    target, immediately_before = settled(lab, slots)
    previous = immediately_before[leader]
    require(target == leader and previous["term"] == initial[leader]["term"],
            "The original term changed during the first public fetch")
    record["before"] = {"voters": immediately_before, "fetch": original, "listener": first}

    process = processes[leader]["id"]
    alive = lab.process_state(process)
    require(alive == voters[leader], "The observed leader process was replaced before SIGKILL")
    cut = lab.control_voter("kill", leader, process)
    require(cut == {"process": process, "exit_code": 137}
            and lab.process_state(process) == {"pid": 0, "running": False, "exit_code": 137},
            "The observed leader did not stay stopped after SIGKILL")
    record["kill"] = {"slot": leader, "term": previous["term"], "pid": alive["pid"], **cut}

    survivors = [slot for slot in slots if slot != leader]
    successor, elected = settled(lab, survivors, previous=previous)
    latest = lab.action(successor, "fetch")
    last = lab.listener(latest["resource"])
    serving, immediately_after = settled(lab, survivors, previous=previous)
    require(serving == successor and immediately_after[successor]["term"] == elected[successor]["term"],
            "The successor term changed during the second public fetch")
    record["after"] = {"voters": immediately_after, "fetch": latest, "listener": last}
    verify_fetches(original, latest, first, last)
    require(lab.process_state(controller) == controller_state, "The port controller process changed")
    require(all(lab.process_state(processes[slot]["id"]) == voters[slot] for slot in survivors),
            "A surviving voter process changed")

    require(lab.action(successor, "destroy").get("destroyed") is True, "The public container did not destroy")
    lab.clean_provider()
    record["destroyed"] = True


def verify_journal(data, process):
    entries = read_journal(data)
    cut = journal_match(entries, 0, JOURNAL_RULES["leader-killed"][0], subject=process)
    require(cut is not None, "Docker did not record the exact leader's SIGKILL and exit 137")
    kills = [i for i, entry in enumerate(entries) if entry[:3] == ("container", "kill", process)
             and entry[3].get("signal") in SIGKILL]
    require(len(kills) == 1, "Docker must record one SIGKILL of the exact observed leader")
    require(not any(entry[:3] == ("container", "start", process) for entry in entries[kills[0]:]),
            "The killed leader restarted during the diagnostic")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("voter-image", "controller-image", "scaffold-image", "colima-profile"):
        parser.add_argument(f"--{name}", required=True)
    for name in ("colima-home", "report", "private"):
        parser.add_argument(f"--{name}", type=Path, required=True)
    args = parser.parse_args()
    report, private = args.report.resolve(), args.private.resolve()
    platform = None
    created_report = False
    record = {"format": 1, "scope": "diagnostic", "configuration": DEPLOYMENT, "status": "failed"}
    try:
        require(not private.is_relative_to(report) and not report.is_relative_to(private),
                "Keep private state and the report in separate roots")
        revision, dirty = source_revision()
        require(not dirty, "Run the diagnostic from committed source")
        manifest = source_manifest(revision=revision)
        driver_digest = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
        require(manifest.get("tools/multi-raft/primitive_port_probe.py") == driver_digest,
                "Build both images from committed source containing this diagnostic driver")
        lab = Colima(args.colima_profile, args.colima_home)
        digests = preflight(lab, args.voter_image, revision, manifest)
        digest = controller_digest(lab, args.controller_image, revision, manifest)
        immutable_image(lab, args.scaffold_image)
        engine_format = "{{.ID}}"
        guest_engine = lab.run(f"docker info --format '{engine_format}'", timeout=10).strip()
        require(guest_engine and guest_engine == lab.docker("info", "--format", engine_format, timeout=10),
                "The guest Engine socket does not match the lab context")
        report.mkdir(mode=0o700, parents=True, exist_ok=False)
        created_report = True
        record.update(source_revision=revision, images={"voter": args.voter_image,
                      "controller": args.controller_image, "scaffold": args.scaffold_image},
                      binaries={**digests, "controller": digest})
        guest = allocate_guest_run(lab)
        ident = "port-owner-" + secrets.token_hex(6)
        stage_image(lab, args.voter_image, report, f"{guest}/report", digests)
        platform = PortLab(lab, args.voter_image, args.controller_image, args.scaffold_image,
                           guest, private, ident)
        record["run"] = ident
        processes, _, rustfs = platform.deploy(INITIAL_VOTERS, digests["voter"], ident)
        record.update(voters=processes, rustfs=rustfs)
        exercise(platform, processes, record)
        record["status"] = "passed"
    except (RunnerError, OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
        record["failure"] = redact(str(error), platform.secret_values() if platform else ())
    finally:
        if platform is not None:
            errors = []
            try:
                teardown = platform.stop()
                record["teardown"] = teardown
                require("teardown" not in teardown, "The Docker diagnostic teardown failed")
                if record["status"] == "passed":
                    killed = record["kill"]["slot"]
                    require(all(teardown.get(slot) == (137 if slot == killed else 0)
                                for slot in range(INITIAL_VOTERS)),
                            "The physical voter shutdown statuses changed")
            except (RunnerError, OSError, ValueError, subprocess.SubprocessError) as error:
                errors.append(platform.control_error(error))
            try:
                journal = getattr(platform, "journal_path", None)
                data = journal.read_bytes() if journal is not None and journal.is_file() else b""
                if data:
                    (report / "journal.jsonl").write_bytes(data)
                    record["journal_sha256"] = hashlib.sha256(data).hexdigest()
                if "kill" in record:
                    verify_journal(data, record["kill"]["process"])
            except (RunnerError, OSError, ValueError) as error:
                errors.append(platform.control_error(error))
            if errors:
                record["status"] = "failed"
                record["cleanup_or_journal_failure"] = errors
        if created_report:
            (report / "port-probe.json").write_text(json.dumps(record, indent=2) + "\n")
    if record["status"] != "passed":
        print(record.get("failure") or record.get("cleanup_or_journal_failure"), file=sys.stderr)
        return 1
    print(report / "port-probe.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
