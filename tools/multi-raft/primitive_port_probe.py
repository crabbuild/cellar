#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Public Docker Port diagnostics with independent RF3 voters.

Use a dedicated, available Colima lab and committed source. The voter and
controller images must both carry that revision and its source inventory.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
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
CONTROLLER_BINARY = "/usr/local/bin/cellule-primitive-port-controller"
CONTROLLER_MANIFEST = "/usr/local/bin/port-controller-source.sha256"
ENGINE_SOCKET = "/var/run/docker.sock"
OWNER_LABEL = "cellule.execution.owner"
LISTENER = ("nc", "-lk", "-p", "8080", "-e", "/bin/sh", "/workspace/container-port-http")
RELAY = ("/bin/busybox", "nc", "127.0.0.1", "8080")
TCP_RELAY = ("/bin/busybox", "nc", "-v", "127.0.0.1", "8080")
SOCKET_STATE = "/sdk/p0/container-port-socket-state"
PROVIDER_LEASE_SECONDS = 90
CONTROLLER_PORT = 7801
CONTROLLER_READY = "Docker port controller listening on "
SDK_TIMEOUT_MS = 5000
DESTROY_RECOVERY_OWNER = 0
HELD_INVOCATION_MS = 30_000
OUTBOUND_TIMEOUT_MS = 15_000
OBSERVE_SECONDS = 90
OBSERVATION_ERRORS = (RunnerError, OSError, ValueError, KeyError, subprocess.SubprocessError)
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

    def __init__(self, lab, voter_image, controller_image, scaffold_image, guest, private, ident, *,
                 deployment, helper_image=None, allow_reopen=False, voter_log="warn"):
        super().__init__(lab, voter_image, guest, private, deployment["namespace"], deployment, ident,
                         log=voter_log)
        self.controller_image = controller_image
        self.scaffold_image = scaffold_image
        self.helper_image = helper_image
        self.allow_reopen = allow_reopen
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
        if self.helper_image is not None:
            options["helper_image"] = self.helper_image
        if self.allow_reopen:
            options["allow_reopen"] = True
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
            if self.deployment.get("container_port_supervision"):
                config["container_port_supervision"] = True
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

    def observe_profile(self):
        expected = {
            "mode": self.mode,
            **{key: self.deployment[key] for key in ("image", "minimum", "target")},
        }
        if self.deployment.get("container_port_supervision"):
            expected["container_port_supervision"] = True
        observations = []
        for voter in self.voters:
            slot = voter["slot"]
            profile = expected
            if self.deployment.get("container_port_supervision"):
                profile = {**expected, "container_port_maintenance_held": slot == DESTROY_RECOVERY_OWNER}
            status, body = self.request(slot, "/observe", 10)
            require(status == 200 and body.get("slot") == slot
                    and body.get("node") == voter["identity"]["node"]
                    and body.get("process") == voter["identity"]["process"]
                    and body.get("standby") is False and body.get("deployment") == profile,
                    f"Voter {slot} did not observe the selected port profile")
            observations.append({"slot": slot, "node": body["node"], "process": body["process"],
                                 "deployment": body["deployment"]})
        return observations

    def action(self, slot, operation, *, timeout_ms=SDK_TIMEOUT_MS):
        self.command_sequence += 1
        status, body = self.command(slot, operation, self.client, self.command_sequence, timeout_ms)
        minimum = self.deployment["minimum"]
        require(status == 200 and body.get("durability") == minimum
                and type(body.get("sequence")) is int and body["sequence"] > 0,
                f"Public container {operation} did not return a receipt at minimum {minimum}: {status} {body}")
        result = body.get("result", {}).get("ok")
        require(isinstance(result, dict), f"Public container {operation} did not return an outcome")
        return {"sequence": body["sequence"], **result}

    def outbound(self, slot, operation):
        return self.action(slot, {"outbound": operation}, timeout_ms=OUTBOUND_TIMEOUT_MS)

    def command(self, slot, operation, client, sequence, timeout_ms):
        expiry = int(self.lab.run("date +%s%3N", timeout=5)) + 60_000
        return self.request(slot, "/sdk/p0/container-port", timeout_ms / 1000 + 5, body=operation, headers={
            "x-command-id": f"{client}:{sequence}",
            "x-command-timeout-ms": str(timeout_ms),
            "x-retry-until-ms": str(expiry),
        })

    def process_state(self, process):
        output = self.lab.docker("inspect", "--format", "{{json .State}}", process, timeout=15)
        value = json.loads(output)
        return {"pid": value["Pid"], "running": value["Running"], "exit_code": value["ExitCode"]}

    def restart_controller(self, original):
        require(self.allow_reopen, "This controller was started without retained restart")
        controller = self.containers["port-controller"]
        require(self.process_state(controller) == original, "The original controller process changed")
        ready = CONTROLLER_READY + f"{self.prefix}.3:{CONTROLLER_PORT}"
        require(self.lab.docker("logs", controller, timeout=10).splitlines().count(ready) == 1,
                "The controller did not have exactly one ready boot")
        old_pid = original["pid"]
        old_start = listener_start(self.lab.run(f"cat /proc/{old_pid}/stat", timeout=10).strip(), old_pid)
        self.lab.docker("stop", "--time", "60", controller, timeout=75)
        stopped = self.process_state(controller)
        require(stopped == {"pid": 0, "running": False, "exit_code": 0},
                f"The original controller did not join: {stopped}")
        self.lab.docker("start", controller, timeout=30)
        deadline = time.monotonic() + 35
        while (remaining := deadline - time.monotonic()) > 0:
            current = self.process_state(controller)
            require(current["running"] and current["pid"] > 0, "The reopened controller exited")
            boots = self.lab.docker("logs", controller, timeout=min(5, remaining)).splitlines().count(ready)
            if boots == 2:
                pid = current["pid"]
                started = listener_start(self.lab.run(f"cat /proc/{pid}/stat", timeout=10).strip(), pid)
                require((pid, started) != (old_pid, old_start), "The original controller still owns the listener")
                return {"container": controller, "before": {**original, "start_ticks": old_start},
                        "stopped": stopped, "after": {**current, "start_ticks": started}}
            require(boots == 1, "The controller was unexpectedly reopened more than once")
            time.sleep(0.1)
        raise RunnerError("The reopened controller did not bind its original listener")

    def resource_state(self, resource, timeout):
        require(RESOURCE.fullmatch(resource) is not None, "Invalid provider Engine resource")
        meta = self.lab.docker(
            "inspect", "--format",
            '{{.Id}} {{.Image}} {{.State.Running}} {{.State.Pid}} {{index .Config.Labels "cellule.execution.owner"}}',
            resource, timeout=timeout,
        ).split()
        require(len(meta) == 5 and meta[:2] == [resource, self.scaffold_image]
                and meta[2] in ("true", "false") and meta[3].isdecimal()
                and meta[4] == self.provider_owner, "The Engine resource is not the original owned scaffold")
        return {"resource": resource, "image": meta[1], "running": meta[2] == "true", "pid": int(meta[3])}

    def listener(self, resource):
        require(RESOURCE.fullmatch(resource) is not None, "Invalid provider Engine resource")
        meta = self.lab.docker("inspect", "--format",
                               '{{.Id}} {{.Image}} {{.State.Running}} {{index .Config.Labels "cellule.execution.owner"}}',
                               resource, timeout=15).split()
        require(meta == [resource, self.scaffold_image, "true", self.provider_owner],
                "The Engine resource is not the running owned scaffold")
        pid = listener_pid(self.lab.docker("top", resource, "-eo", "pid,args", timeout=15))
        stat = self.lab.run(f"cat /proc/{pid}/stat", timeout=10).strip()
        return {"resource": resource, "pid": pid, "start_ticks": listener_start(stat, pid)}

    def application_process(self, resource):
        require(RESOURCE.fullmatch(resource) is not None, "Invalid provider Engine resource")
        meta = self.lab.docker(
            "inspect", "--format",
            '{{.Id}} {{.Image}} {{.State.Running}} {{index .Config.Labels "cellule.execution.owner"}} {{.State.Pid}}',
            resource, timeout=15,
        ).split()
        require(len(meta) == 5 and meta[:4] == [resource, self.scaffold_image, "true", self.provider_owner]
                and meta[4].isdecimal() and int(meta[4]) > 0, "The Engine resource is not the owned egress app")
        pid = int(meta[4])
        stat = self.lab.run(f"cat /proc/{pid}/stat", timeout=10).strip()
        return {"resource": resource, "pid": pid, "start_ticks": listener_start(stat, pid)}

    def relay(self, resource, timeout=15):
        relays = self.relays(resource, timeout)
        require(len(relays) <= 1, "More than one physical port relay is running")
        return relays[0] if relays else None

    def relays(self, resource, timeout):
        require(RESOURCE.fullmatch(resource) is not None, "Invalid provider Engine resource")
        output = self.lab.docker("top", resource, "-eo", "pid,args", timeout=timeout)
        relays = []
        for pid in sorted(matching_pids(output, RELAY, TCP_RELAY)):
            path = f"/proc/{pid}/stat"
            stat = self.lab.run(f"if test -e {path}; then cat {path} || test ! -e {path}; fi",
                                timeout=timeout).strip()
            if stat:
                relays.append({"pid": pid, "start_ticks": listener_start(stat, pid)})
        return relays

    def websocket_upgrades(self, resource, timeout):
        require(RESOURCE.fullmatch(resource) is not None, "Invalid provider Engine resource")
        output = self.lab.docker("exec", resource, "/bin/busybox", "wc", "-c",
                                 "/workspace/container-port-upgrades", timeout=timeout).split()
        require(len(output) == 2 and output[0].isdecimal()
                and output[1] == "/workspace/container-port-upgrades",
                "The Engine did not report the WebSocket handshake count")
        return int(output[0])

    def websocket_close_witnesses(self, resource, timeout):
        require(RESOURCE.fullmatch(resource) is not None, "Invalid provider Engine resource")
        return self.lab.docker("exec", resource, "/bin/busybox", "cat",
                               "/workspace/container-port-close-witness", timeout=timeout).splitlines()

    def owned_resources(self, timeout):
        return self.lab.docker("ps", "--all", "--quiet", "--no-trunc", "--filter",
                               f"label={OWNER_LABEL}={self.provider_owner}", timeout=timeout).split()

    def clean_provider(self):
        require(not self.owned_resources(15), "A Docker application survived public Destroy")

    def engine_time(self):
        timestamp = self.lab.run("date -u +%Y-%m-%dT%H:%M:%S.%NZ", timeout=5).strip()
        require(re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{9}Z", timestamp),
                "The Docker guest did not report an RFC 3339 event cut")
        return timestamp

    def engine_event(self, identifier, action, since, until):
        require(RESOURCE.fullmatch(identifier) is not None, "Invalid Docker event subject")
        lines = self.lab.docker(
            "events", "--since", since, "--until", until, "--filter", "type=container",
            "--filter", f"container={identifier}", "--filter", f"event={action}",
            "--format", "{{json .}}", timeout=10).splitlines()
        require(len(lines) == 1, f"Docker did not record exactly one {action} for the selected container")
        event = json.loads(lines[0])
        require(event["Type"] == "container" and event["Action"] == action
                and event["Actor"]["ID"] == identifier and type(event["timeNano"]) is int
                and event["timeNano"] > 0, "Docker returned an invalid event witness")
        return event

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


def matching_pids(output, *commands):
    pids = []
    for row in output.splitlines()[1:]:
        fields = row.split()
        if fields and tuple(fields[1:]) in commands and fields[0].isdecimal() and int(fields[0]) > 0:
            pids.append(int(fields[0]))
    return pids


def listener_pid(output):
    pids = matching_pids(output, LISTENER)
    require(len(pids) == 1, "Docker must report exactly one owned HTTP listener")
    return pids[0]


def listener_start(stat, pid):
    # Linux field 2 is the parenthesized process name and may contain spaces.
    prefix, separator, remainder = stat.rpartition(") ")
    fields = remainder.split()
    require(separator and prefix.startswith(f"{pid} (") and len(fields) >= 20
            and fields[19].isdecimal() and int(fields[19]) > 0, "Invalid listener process start time")
    return int(fields[19])


def group_identity(view):
    return tuple(view.get(name) for name in ("namespace", "group", "incarnation", "membership_revision"))


def agreed_leader(views, *, previous=None):
    """Return the slot of the leader only if every observed voter agrees."""
    if not views:
        return None
    group = next(iter(views.values()))
    term, member = group.get("term"), group.get("leader")
    if type(term) is not int or term <= 0 or type(member) is not int or member - 1 not in views:
        return None
    history = group_identity(group)
    if history[0] != "probe" or not all(history):
        return None
    for slot, replica in views.items():
        if (replica.get("member") != slot + 1 or replica.get("term") != term
                or replica.get("leader") != member or group_identity(replica) != history):
            return None
    leader = views[member - 1]
    if not leader.get("ready"):
        return None
    if previous is not None and (term <= previous["term"]
                                 or group_identity(previous) != history
                                 or leader["committed"] <= previous["committed"]):
        return None
    return member - 1


def settled(lab, slots, *, previous=None, deadline=None, transfer_target=None):
    if deadline is None:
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
                if transfer_target is None:
                    return leader, views
                committed = views[leader]["committed"]
                applied = views[transfer_target].get("applied")
                if (views[leader].get("applied") == committed
                        and type(applied) is int and applied >= committed):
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


def start_fixture(lab, processes, record, *, initialize_listener=True):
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
    if initialize_listener:
        require(lab.action(leader, "start").get("started") is True, "The public port listener did not start")
    return controller_state, voters


def exercise(lab, processes, record):
    slots = list(range(INITIAL_VOTERS))
    controller = lab.containers["port-controller"]
    controller_state, voters = start_fixture(lab, processes, record)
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

    record["kill"] = kill_voter(lab, processes, voters, leader, previous["term"])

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


def record_failure_observation(lab, record, resource, observation):
    # Sample before teardown for diagnosis only. This may be past the acceptance
    # deadline and cannot turn a failure into a success.
    try:
        engine = lab.resource_state(resource, timeout=5)
    except OBSERVATION_ERRORS:
        engine = None
    record["failure_observation"] = {"resource": resource, **observation, "engine_after_failure": engine}


def exercise_destroy_recovery(lab, processes, record):
    controller, voters = start_fixture(lab, processes, record, initialize_listener=False)
    slots = list(range(INITIAL_VOTERS))
    owner = DESTROY_RECOVERY_OWNER
    leader, views = settled(lab, slots, transfer_target=owner)
    leader, opening = transfer(lab, slots, leader, views, owner)
    require(leader == owner, "The recovery command needs the voter with held maintenance")
    require(lab.action(leader, "start").get("started") is True, "The public port listener did not start")
    opened = lab.action(leader, "fetch")
    resource = opened["resource"]
    require(opened["hits"] == 1 and RESOURCE.fullmatch(resource) is not None
            and lab.owned_resources(5) == [resource],
            "Recovery requires one matching original Engine resource")
    listener = lab.listener(resource)
    since = lab.engine_time()

    # The ordinary public receipt proves the pending intent. From here on
    # only peer/process controls and read-only observations may run.
    pending = lab.action(leader, "stage-delete")
    require(pending["resource"] == resource and pending["generation"] == opened["generation"]
            and type(pending["revision"]) is int and pending["revision"] > 0
            and pending["intent"] == "deleted" and pending["observation"] == "pending"
            and pending["sequence"] > opened["sequence"],
            "The staged Delete did not prove pending retirement of the original generation")
    record["pending_delete"] = pending
    serving, before_kill = settled(lab, slots)
    previous = before_kill[owner]
    require(serving == owner and previous["term"] == opening[owner]["term"]
            and group_identity(previous) == group_identity(opening[owner])
            and previous["committed"] > opening[owner]["committed"],
            "The held voter did not retain the term that proved pending Delete")
    require(lab.owned_resources(5) == [resource] and lab.listener(resource) == listener,
            "The original Engine resource was not live at the pending-intent cut")
    record["before_kill"] = {"voters": before_kill, "listener": listener}
    record["kill"] = kill_voter(lab, processes, voters, owner, previous["term"])

    survivors = [slot for slot in slots if slot != owner]
    started = time.monotonic()
    deadline = started + OBSERVE_SECONDS
    observation = {}
    try:
        successor, after_kill = settled(lab, survivors, previous=previous, deadline=deadline)
        record["after_kill"] = {"leader": successor, "voters": after_kill}
        while (remaining := deadline - time.monotonic()) > 0:
            try:
                owned = lab.owned_resources(min(5, remaining))
            except subprocess.TimeoutExpired:
                # A Docker CLI timeout does not establish the Engine's state.
                observation["last_engine_read"] = "timeout"
            else:
                observed = time.monotonic()
                observation["last_engine_read"] = "observed"
                observation["original_last_listed"] = resource in owned
                observation["original_last_listed_at_ms"] = int((observed - started) * 1000)
                if not owned:
                    require(observed <= deadline, "Provider cleanup was first observed after its deadline")
                    break
                require(owned == [resource], "Provider recovery changed the original Engine resource")
            time.sleep(0.1)
        else:
            raise RunnerError("Autonomous provider recovery did not remove the original Engine resource")
        serving, after_cleanup = settled(lab, survivors, previous=previous, deadline=deadline)
        require(serving == successor
                and after_cleanup[successor]["term"] == after_kill[successor]["term"]
                and group_identity(after_cleanup[successor]) == group_identity(after_kill[successor]),
                "The observed successor term or survivor roster changed during provider recovery")
        require(lab.process_state(lab.containers["port-controller"]) == controller
                and all(lab.process_state(processes[slot]["id"]) == voters[slot] for slot in survivors)
                and lab.process_state(processes[owner]["id"]) == {"pid": 0, "running": False, "exit_code": 137},
                "A fixture process changed before autonomous cleanup completed")
        until = lab.engine_time()
        death = lab.engine_event(record["kill"]["process"], "die", since, until)
        deletion = lab.engine_event(resource, "destroy", since, until)
        require(death["Actor"]["Attributes"]["exitCode"] == "137" and death["timeNano"] < deletion["timeNano"],
                "Docker did not remove the original resource after the observed voter died")
    except OBSERVATION_ERRORS:
        record_failure_observation(lab, record, resource, observation)
        raise
    record["autonomous_cleanup"] = {
        "resource": resource, "generation": pending["generation"], "voters": after_cleanup,
        "voter_die_ns": death["timeNano"], "resource_destroy_ns": deletion["timeNano"],
    }


def kill_voter(lab, processes, voters, slot, term):
    process = processes[slot]["id"]
    alive = lab.process_state(process)
    require(alive == voters[slot], "The observed voter process was replaced before SIGKILL")
    cut = lab.control_voter("kill", slot, process)
    require(cut == {"process": process, "exit_code": 137}
            and lab.process_state(process) == {"pid": 0, "running": False, "exit_code": 137},
            "The observed voter did not stay stopped after SIGKILL")
    return {"slot": slot, "term": term, "pid": alive["pid"], **cut}


def transfer(lab, slots, leader, views, target, *, deadline=None):
    if leader == target:
        return leader, views
    previous = views[leader]
    timeout = 10 if deadline is None else min(10, deadline - time.monotonic())
    require(timeout > 0, "The port invocation expired before leadership transfer")
    status, result = lab.request(leader, "/transfer/probe", timeout, body={
        "member": target + 1, "term": previous["term"], "revision": previous["membership_revision"],
    })
    require(status == 202 and result == {"member": target + 1, "term": previous["term"]},
            "Probe leadership transfer did not accept the observed term")
    successor, voters = settled(lab, slots, previous=previous, deadline=deadline)
    require(successor == target, "The intended transfer target did not become leader")
    return successor, voters


def socket_state(lab, slot, timeout, *, allow_unavailable=False):
    status, state = lab.request(slot, SOCKET_STATE, timeout, headers={"x-query-id": secrets.token_hex(16)})
    if allow_unavailable and status == 503:
        return None
    require(status == 200, f"The public port socket state query returned {status}")
    return state


def wait_frames(lab, leader, socket, frames):
    deadline = time.monotonic() + 15
    opened = None
    while time.monotonic() < deadline:
        state = socket_state(lab, leader, min(5, deadline - time.monotonic()))
        if state is not None:
            require(state["id"] == socket and not state["closes"], "The leased socket changed or closed")
            require(state["frames"] == frames[:len(state["frames"])],
                    f"The socket frames were duplicated or reordered: {state['frames']}")
            opened = state["opened"]
            if opened is True and state["frames"] == frames:
                return state
        time.sleep(0.1)
    raise RunnerError(f"The public leased socket did not commit frames {frames}, last opened state {opened}")


def checked_owner_socket(state, socket, expected_frames):
    require(isinstance(state, dict) and state.get("id") == socket and state.get("frames") == expected_frames,
            "The leased socket changed while awaiting owner loss")
    require(state["closes"] in ([], [{"code": 1006, "reason": "", "was_clean": False}]),
            "Socket-owner loss must commit exactly one abnormal close")
    return {"id": socket, "frames": state["frames"], "closes": state["closes"]}


def late_socket_sample(state, socket, expected_frames, elapsed_ms):
    sample = {"read": "unavailable", "at_ms": elapsed_ms}
    if state is not None:
        try:
            sample["state"] = checked_owner_socket(state, socket, expected_frames)
        except (RunnerError, KeyError):
            sample["read"] = "unexpected"
        else:
            sample["read"] = "observed"
    return sample


def await_owner_close(lab, leader, socket, expected_frames, endpoint, expected_relay, deadline, *, observation):
    started = deadline - PROVIDER_LEASE_SECONDS
    closed = gone = None
    while time.monotonic() < deadline:
        left = deadline - time.monotonic()
        if gone is None and left > 0:
            relay = lab.relay(endpoint["resource"], min(5, left))
            observed = time.monotonic()
            require(relay is None or relay == expected_relay, "Socket-owner loss replaced the provider relay")
            observation["last_relay"] = relay
            observation["last_relay_at_ms"] = int((observed - started) * 1000)
            if relay is None and observed <= deadline:
                gone = observed
                observation["relay_gone_ms"] = observation["last_relay_at_ms"]
        left = deadline - time.monotonic()
        if closed is None and left > 0:
            state = socket_state(lab, leader, min(5, left), allow_unavailable=True)
            observed = time.monotonic()
            elapsed_ms = int((observed - started) * 1000)
            if observed > deadline:
                observation["socket_after_deadline"] = late_socket_sample(state, socket, expected_frames, elapsed_ms)
                break
            observation["last_socket_read"] = "unavailable" if state is None else "observed"
            observation["last_socket_read_at_ms"] = elapsed_ms
            if state is not None:
                observation["last_socket_state"] = checked_owner_socket(state, socket, expected_frames)
                observation["last_socket_state_at_ms"] = observation["last_socket_read_at_ms"]
                if state["closes"]:
                    closed = observed
                    observation["close_ms"] = observation["last_socket_state_at_ms"]
        if closed is not None and gone is not None:
            return {"state": state, "close_ms": observation["close_ms"],
                    "relay_gone_ms": observation["relay_gone_ms"]}
        time.sleep(0.1)
    if closed is None and "socket_after_deadline" not in observation:
        # Diagnose the missing witness without extending the acceptance window.
        try:
            late_state = socket_state(lab, leader, 2, allow_unavailable=True)
        except OBSERVATION_ERRORS:
            late_state = None
        elapsed_ms = int((time.monotonic() - started) * 1000)
        observation["socket_after_deadline"] = late_socket_sample(late_state, socket, expected_frames, elapsed_ms)
    raise RunnerError("The socket did not close and remove its relay within the 90-second owner lease")


def exercise_leased(lab, processes, record):
    slots = list(range(INITIAL_VOTERS))
    controller_state, voters = start_fixture(lab, processes, record)
    owner, initial = settled(lab, slots)
    require(lab.action(owner, "decline")["status"] == 302, "The declined port upgrade was not preserved")
    socket = lab.action(owner, "upgrade")["id"]
    require(type(socket) is int and socket > 0, "The public WebSocket upgrade returned no identity")
    opened = time.monotonic()
    expired_open = opened + SDK_TIMEOUT_MS / 1000
    frames = ["0"]
    wait_frames(lab, owner, socket, frames)
    owner_after, views = settled(lab, slots)
    require(owner_after == owner and views[owner]["term"] == initial[owner]["term"],
            "The opening term changed before socket ownership was recorded")

    endpoint = lab.action(owner, "socket-endpoint")
    require(endpoint["generation"] > 0 and endpoint["hits"] == 1, "Expected one leased port upgrade")
    resource = endpoint["resource"]
    listener = lab.listener(resource)
    relay = lab.relay(resource)
    require(relay is not None, "The leased provider relay did not start")
    record["opening"] = {"owner": owner, "socket": socket, "endpoint": endpoint,
                         "listener": listener, "relay": relay, "voters": views}

    frames.append("1")
    require(lab.action(owner, {"send": "1"})["id"] == socket, "The original send used another socket")
    record["opening"]["state"] = wait_frames(lab, owner, socket, frames)

    leader, moved = transfer(lab, slots, owner, views, (owner + 1) % INITIAL_VOTERS)
    time.sleep(max(0, expired_open - time.monotonic()))
    frames.append("2")
    require(lab.action(leader, {"send": "2"})["id"] == socket, "Transfer changed the leased socket")
    record["transfer"] = {"voters": moved, "state": wait_frames(lab, leader, socket, frames),
                          "open_age_ms": int((time.monotonic() - opened) * 1000)}
    target, current = settled(lab, slots)
    require(target == leader and current[leader]["term"] == moved[leader]["term"],
            "The leader changed before its scheduled SIGKILL")
    record["kill"] = kill_voter(lab, processes, voters, leader, current[leader]["term"])

    survivors = [slot for slot in slots if slot != leader]
    successor, successful = settled(lab, survivors, previous=current[leader])
    frames.append("3")
    require(lab.action(successor, {"send": "3"})["id"] == socket, "Leader loss changed the leased socket")
    proof = wait_frames(lab, successor, socket, frames)
    serving, after_send = settled(lab, survivors, previous=current[leader])
    require(serving == successor and after_send[successor]["term"] == successful[successor]["term"],
            "The successor term changed during the post-SIGKILL frame")
    require(lab.listener(resource) == listener and lab.relay(resource) == relay,
            "Leader loss changed the physical listener or relay identity")
    require(lab.process_state(processes[owner]["id"]) == voters[owner],
            "The socket owner did not survive the leader's SIGKILL")
    record["survived"] = {"voters": after_send, "state": proof, "listener": listener, "relay": relay}

    restarted = processes[leader]["id"]
    require(lab.control_voter("start", leader, restarted) == {"process": restarted},
            "The first killed voter did not restart on its retained disk")
    voters[leader] = lab.process_state(restarted)
    require(voters[leader]["running"] and voters[leader]["pid"] > 0
            and voters[leader]["pid"] != record["kill"]["pid"],
            "The retained restart did not start a distinct process")
    record["restored"] = {"process": restarted, "pid": voters[leader]["pid"]}
    final_leader, joined = settled(lab, slots)
    if final_leader == owner:
        final_leader, joined = transfer(lab, slots, owner, joined, successor if successor != owner else leader)
    require(final_leader != owner and joined[final_leader]["leader"] == final_leader + 1
            and group_identity(joined[final_leader]) == group_identity(initial[owner])
            and joined[final_leader]["term"] >= successful[successor]["term"],
            "Independent socket-owner loss requires a serving leader in the original group")
    record["restored"]["voters"] = joined
    require(lab.listener(resource) == listener and lab.relay(resource) == relay,
            "The original relay did not survive long enough to test socket-owner loss")

    deadline = time.monotonic() + PROVIDER_LEASE_SECONDS
    record["socket_owner_kill"] = kill_voter(lab, processes, voters, owner, joined[owner]["term"])
    survivors = [slot for slot in slots if slot != owner]
    observation = {}
    try:
        final_leader, final = settled(lab, survivors, deadline=deadline)
        require(group_identity(final[final_leader]) == group_identity(joined[owner])
                and final[final_leader]["term"] >= joined[owner]["term"],
                "The socket-owner loss changed the Probe group or regressed its term")
        owner_loss = await_owner_close(
            lab, final_leader, socket, frames, endpoint, relay, deadline, observation=observation)
    except OBSERVATION_ERRORS:
        record_failure_observation(lab, record, resource, observation)
        raise
    record["owner_loss"] = {"voters": final, **owner_loss}
    require(socket_state(lab, final_leader, 5) == record["owner_loss"]["state"],
            "The committed close or ordered frame history changed")
    final_endpoint = lab.action(final_leader, "socket-endpoint")
    require(all(final_endpoint[key] == endpoint[key] for key in ("generation", "resource", "hits"))
            and lab.listener(resource) == listener and lab.relay(resource) is None,
            "Owner loss changed the server or re-opened the leased port")
    record["owner_loss"]["endpoint"] = final_endpoint
    require(lab.process_state(lab.containers["port-controller"]) == controller_state,
            "The port controller process changed")
    require(all(lab.process_state(processes[slot]["id"]) == voters[slot] for slot in survivors),
            "A voter surviving socket-owner loss was replaced")
    require(lab.action(final_leader, "destroy").get("destroyed") is True, "The public container did not destroy")
    lab.clean_provider()
    record["destroyed"] = True


def leased_generation(lab, leader):
    socket = lab.action(leader, "upgrade")["id"]
    require(type(socket) is int and socket > 0, "The generation did not return a leased socket")
    wait_frames(lab, leader, socket, ["0"])
    endpoint = lab.action(leader, "socket-endpoint")
    require(endpoint["generation"] > 0 and endpoint["hits"] == 1,
            "The generation did not perform exactly one upgrade")
    resource = endpoint["resource"]
    listener = lab.listener(resource)
    relay = lab.relay(resource)
    require(relay is not None, "The generation has no live leased provider relay")
    return {"socket": socket, "endpoint": endpoint, "listener": listener, "relay": relay}


def check_retired_processes(lab, generation):
    for label in ("listener", "relay"):
        process = generation[label]
        pid = process["pid"]
        require(type(pid) is int and pid > 0, "Invalid generation process ID")
        path = f"/proc/{pid}/stat"
        stat = lab.lab.run(f"if test -e {path}; then cat {path} || test ! -e {path}; fi", timeout=5).strip()
        require(not stat or listener_start(stat, pid) != process["start_ticks"],
                f"The original {label} still ran after provider retirement")


def wait_socket_close(lab, leader, socket, expected_close, deadline, *, allow_initial_empty=False):
    while (left := deadline - time.monotonic()) > 0:
        state = socket_state(lab, leader, min(5, left), allow_unavailable=True)
        if state is not None:
            frames = state["frames"]
            require(state["id"] == socket and (frames == ["0"] or (allow_initial_empty and frames == [])),
                    "Closing changed the open socket's identity or frames")
            if state["closes"]:
                require(frames == ["0"] and state["closes"] == [expected_close],
                        f"The socket must commit its first frame and exactly one close: {expected_close}")
                require(time.monotonic() <= deadline, "The close was observed after its deadline")
                return state
            allow_initial_empty = frames == [] and allow_initial_empty
        time.sleep(0.1)
    raise RunnerError("The leased socket did not commit its close")

def wait_generation_close(lab, leader, generation, deadline):
    return wait_socket_close(lab, leader, generation["socket"],
                             {"code": 1006, "reason": "", "was_clean": False}, deadline)


def check_retired_generation(lab, leader, generation):
    resource = generation["endpoint"]["resource"]
    require(RESOURCE.fullmatch(resource) is not None, "Invalid provider Engine resource")
    listed = lab.lab.docker("ps", "--all", "--quiet", "--no-trunc", "--filter", f"id={resource}", timeout=10)
    require(not listed.strip(), "The public command returned before the old Engine resource was removed")
    check_retired_processes(lab, generation)
    return wait_generation_close(lab, leader, generation, time.monotonic() + PROVIDER_LEASE_SECONDS)


def exercise_leased_generation(lab, processes, record):
    slots = list(range(INITIAL_VOTERS))
    controller_state, voters = start_fixture(lab, processes, record)
    leader, before = settled(lab, slots)
    original = leased_generation(lab, leader)
    record["before_replacement"] = original

    replacement = lab.action(leader, "start")
    require(replacement.get("started") is True, "The public replacing start did not finish")
    record["replacement"] = {"receipt": replacement, "close": check_retired_generation(lab, leader, original)}
    current = leased_generation(lab, leader)
    require(current["endpoint"]["generation"] > original["endpoint"]["generation"]
            and current["endpoint"]["resource"] != original["endpoint"]["resource"]
            and current["socket"] != original["socket"],
            "Replacing start did not allocate a new container generation and socket")
    record["before_destroy"] = current

    destroyed = lab.action(leader, "destroy")
    require(destroyed.get("destroyed") is True, "The public container did not destroy")
    record["destroy"] = {"receipt": destroyed, "close": check_retired_generation(lab, leader, current)}
    final_leader, after = settled(lab, slots)
    require(final_leader == leader and group_identity(after[leader]) == group_identity(before[leader])
            and after[leader]["term"] == before[leader]["term"],
            "A leadership change interfered with the generation diagnostic")
    record["voters"] = after
    require(lab.process_state(lab.containers["port-controller"]) == controller_state
            and all(lab.process_state(processes[slot]["id"]) == voters[slot] for slot in slots),
            "The diagnostic changed a voter or controller process")
    lab.clean_provider()
    record["destroyed"] = True


def exercise_provider_restart(lab, processes, record):
    slots = list(range(INITIAL_VOTERS))
    controller, voters = start_fixture(lab, processes, record)
    leader, before = settled(lab, slots)
    original = leased_generation(lab, leader)
    record["original_socket"] = original

    deadline = time.monotonic() + PROVIDER_LEASE_SECONDS
    record["provider_restart"] = lab.restart_controller(controller)
    resource = original["endpoint"]["resource"]
    retained = lab.process_state(resource)
    require(retained["running"] is False and retained["pid"] == 0,
            "The reopened provider did not fence the original Engine resource")
    check_retired_processes(lab, original)
    close = wait_generation_close(lab, leader, original, deadline)
    record["provider_close"] = {"socket": close, "retained": retained}

    # This public command must authenticate to the reopened provider with the
    # manifests already loaded by the original voters.
    destroyed = lab.action(leader, "destroy")
    require(destroyed.get("destroyed") is True, "The reopened provider did not accept public Destroy")
    require(socket_state(lab, leader, 5) == close, "The reopened provider changed the committed close")
    stable, after = settled(lab, slots)
    require(stable == leader and after[leader]["term"] == before[leader]["term"]
            and group_identity(after[leader]) == group_identity(before[leader]),
            "A leadership change interfered with the provider restart")
    require(all(lab.process_state(processes[slot]["id"]) == voters[slot] for slot in slots),
            "The provider restart changed a voter process")
    lab.clean_provider()
    record.update(destroy=destroyed, destroyed=True, voters=after)


def wait_close_witnesses(lab, resource, expected):
    deadline = time.monotonic() + 15
    while (remaining := deadline - time.monotonic()) > 0:
        witnesses = lab.websocket_close_witnesses(resource, min(5, remaining))
        require(witnesses == expected[:len(witnesses)], "Unexpected server close witnesses")
        if witnesses == expected:
            require(time.monotonic() <= deadline, "The server close arrived after its deadline")
            return witnesses
        time.sleep(0.1)
    raise RunnerError("The server did not read the expected close")


def exercise_leased_close(lab, processes, record):
    slots = list(range(INITIAL_VOTERS))
    controller, voters = start_fixture(lab, processes, record)
    leader, before = settled(lab, slots)
    peer = lab.action(leader, "upgrade-peer-close")["id"]
    require(type(peer) is int and peer > 0, "The public peer-close upgrade did not return a socket")
    peer_close = wait_socket_close(lab, leader, peer, {"code": 1000, "reason": "peer", "was_clean": True},
                                   time.monotonic() + 15, allow_initial_empty=True)
    first = lab.action(leader, "socket-endpoint")
    require(first["generation"] > 0 and first["hits"] == 1, "Expected one public peer-close upgrade")
    resource = first["resource"]
    listener = lab.listener(resource)
    wait_close_witnesses(lab, resource, ["peer"])
    cell = lab.action(leader, "upgrade-cell-close")["id"]
    require(type(cell) is int and cell > 0 and peer != cell,
            "The public close checks did not open two distinct sockets")
    wait_frames(lab, leader, cell, ["0"])
    endpoint = lab.action(leader, "socket-endpoint")
    require(endpoint["generation"] == first["generation"] and endpoint["resource"] == resource
            and endpoint["hits"] == 2, "Expected two public upgrades on the original generation")
    require(lab.action(leader, "close")["id"] == cell, "The public close addressed another socket")
    cell_close = wait_socket_close(lab, leader, cell, {"code": 1000, "reason": "cell", "was_clean": True},
                                   time.monotonic() + 15)
    witnesses = wait_close_witnesses(lab, resource, ["peer", "cell"])
    record["close"] = {"peer": peer_close, "cell": cell_close, "server": witnesses, "listener": listener}

    stable, after = settled(lab, slots)
    require(stable == leader and after[leader]["term"] == before[leader]["term"]
            and group_identity(after[leader]) == group_identity(before[leader])
            and lab.listener(resource) == listener,
            "The close diagnostic changed its group or Engine listener")
    require(lab.process_state(lab.containers["port-controller"]) == controller
            and all(lab.process_state(processes[slot]["id"]) == voters[slot] for slot in slots),
            "The close diagnostic changed a voter or controller process")
    require(lab.action(leader, "destroy").get("destroyed") is True, "The public container did not destroy")
    lab.clean_provider()
    record.update(destroyed=True, voters=after)


def require_invocation_pending(pending):
    if pending.done():
        status, body = pending.result()
        raise RunnerError(
            f"Held invocation finished before leadership transfer, HTTP {status}, "
            f"failure {body.get('failure')!r}, ambiguous {body.get('ambiguous')!r}"
        )


def wait_relays(lab, resource, count, deadline, *, pending=None, upgrades=None):
    while (remaining := deadline - time.monotonic()) > 0:
        if pending is not None:
            require_invocation_pending(pending)
        relays = lab.relays(resource, min(3, remaining))
        require(len(relays) <= 2, "Unexpected additional invocation relays")
        if len(relays) == count:
            if upgrades is None:
                ready = True
            else:
                hits = lab.websocket_upgrades(resource, min(3, remaining))
                require(hits <= upgrades, "The held invocation exceeded its WebSocket handshake count")
                ready = hits == upgrades
            if ready and time.monotonic() < deadline:
                return relays
        time.sleep(0.1)
    raise RunnerError(f"The Engine did not show {count} invocation relays before the deadline")


def exercise_invocation_relays(lab, processes, record):
    slots = list(range(INITIAL_VOTERS))
    controller_state, voters = start_fixture(lab, processes, record)
    leader, views = settled(lab, slots)
    expected_exchange = {"tcp": "0", "websocket": "1"}
    initial = lab.action(leader, "invocation-relays")
    require({key: initial.get(key) for key in expected_exchange} == expected_exchange,
            "The original invocation did not exchange bytes over both relays")
    before = lab.action(leader, "socket-endpoint")
    require(before["generation"] > 0 and before["hits"] == 1, "Expected one invocation upgrade")
    resource = before["resource"]
    listener = lab.listener(resource)
    wait_relays(lab, resource, 0, time.monotonic() + SDK_TIMEOUT_MS / 1000)

    client = secrets.token_hex(16)
    with ThreadPoolExecutor(max_workers=1) as worker:
        deadline = time.monotonic() + HELD_INVOCATION_MS / 1000
        pending = worker.submit(lab.command, leader, "hold-invocation-relays",
                                client, 1, HELD_INVOCATION_MS)
        relays = wait_relays(lab, resource, 2, deadline, pending=pending, upgrades=2)
        target = (leader + 1) % INITIAL_VOTERS
        owner, opening = settled(lab, slots, deadline=deadline, transfer_target=target)
        remaining = deadline - time.monotonic()
        require_invocation_pending(pending)
        require(owner == leader and opening[owner]["term"] == views[leader]["term"] and remaining > 0
                and lab.relays(resource, min(3, remaining)) == relays,
                "The original term, relays, or invocation changed before the cut")
        require_invocation_pending(pending)
        record["before"] = {"voters": opening, "endpoint": before, "listener": listener,
                            "relays": relays, "exchange": initial}
        successor, moved = transfer(lab, slots, leader, opening, target, deadline=deadline)
        # A new-term SDK operation reconciles the controller while the old
        # invocation's original deadline is still live.
        reconciled = lab.action(successor, "socket-endpoint")
        wait_relays(lab, resource, 0, deadline)
        closed_with_ms_left = int((deadline - time.monotonic()) * 1000)
        status, refusal = pending.result()
        require(status in (409, 503, 504)
                and isinstance(refusal.get("failure"), str)
                and type(refusal.get("ambiguous")) is bool,
                "The old invocation did not return a public refusal")
        if status == 409:
            require(refusal.get("command") == f"{client}:1" and refusal.get("ambiguous") is False,
                    "Interruption did not prove the original invocation")
        record["transfer"] = {"voters": moved, "endpoint": reconciled,
                              "closed_with_ms_left": closed_with_ms_left,
                              "refusal": {"status": status, **refusal}}

    require(reconciled["resource"] == resource and reconciled["generation"] == before["generation"]
            and reconciled["hits"] == 2 and lab.listener(resource) == listener,
            "A term change replaced the container or changed the original handshakes")
    latest = lab.action(successor, "invocation-relays")
    require({key: latest.get(key) for key in expected_exchange} == expected_exchange,
            "The successor did not exchange bytes over fresh invocation relays")
    after = lab.action(successor, "socket-endpoint")
    wait_relays(lab, resource, 0, time.monotonic() + SDK_TIMEOUT_MS / 1000)
    require(after["resource"] == resource and after["generation"] == before["generation"]
            and after["hits"] == 3 and lab.listener(resource) == listener,
            "The successor changed the physical server or performed extra WebSocket handshakes")
    require(lab.process_state(lab.containers["port-controller"]) == controller_state
            and all(lab.process_state(processes[slot]["id"]) == voters[slot] for slot in slots),
            "A process changed during the term-only relay cut")
    record["after"] = {"endpoint": after, "listener": listener, "exchange": latest}
    require(lab.action(successor, "destroy").get("destroyed") is True, "The public container did not destroy")
    lab.clean_provider()
    record["destroyed"] = True


def verify_outbound_generation(expected, latest):
    require(type(expected["generation"]) is int and expected["generation"] > 0
            and (latest["generation"], latest["resource"]) == (expected["generation"], expected["resource"]),
            "The outbound operation changed the container resource or generation")


def install_and_request(lab, leader, expected):
    for operation in ("install-http", "http", "install-https", "https"):
        result = lab.outbound(leader, operation)
        verify_outbound_generation(expected, result)
    ca = result["ca_sha256"]
    require(isinstance(ca, str) and RESOURCE.fullmatch(ca), "The egress provider did not expose a CA digest")
    return ca


def exercise_outbound(lab, processes, record):
    slots = list(range(INITIAL_VOTERS))
    controller_state, voters = start_fixture(lab, processes, record, initialize_listener=False)
    leader, opening = settled(lab, slots)
    started = lab.outbound(leader, "start")
    resource = started["resource"]
    old_ca = install_and_request(lab, leader, started)
    owner, before = settled(lab, slots)
    require(owner == leader and before[owner]["term"] == opening[leader]["term"],
            "The rule owner's term changed before its SIGKILL")
    # The first rule activates the confirmed binding after Start. Observe
    # the application of that claim at the cut, after the setup traffic.
    application = lab.application_process(resource)
    record["before"] = {"voters": before, "application": application, "ca_sha256": old_ca,
                        "generation": started["generation"]}
    record["kill"] = kill_voter(lab, processes, voters, owner, before[owner]["term"])

    survivors = [slot for slot in slots if slot != owner]
    successor, after = settled(lab, survivors, previous=before[owner])
    refused = lab.outbound(successor, "unconfigured")
    verify_outbound_generation(started, refused)
    new_ca = install_and_request(lab, successor, started)
    require(new_ca != old_ca, "The new execution claim reused the old provider CA")
    stable, views = settled(lab, survivors, previous=before[owner])
    record["after"] = {"voters": views, "ca_sha256": new_ca, "unconfigured": refused}
    require(stable == successor and views[stable]["term"] == after[successor]["term"],
            f"Outbound traffic changed the successor from slot {successor} term {after[successor]['term']} "
            f"to slot {stable} term {views[stable]['term']}")
    observed_application = lab.application_process(resource)
    record["after"]["application"] = observed_application
    require(observed_application == application,
            "The successor did not preserve the running Engine application")
    require(lab.process_state(lab.containers["port-controller"]) == controller_state
            and all(lab.process_state(processes[slot]["id"]) == voters[slot] for slot in survivors),
            "A surviving voter or the controller process changed during the outbound cut")
    require(lab.action(successor, "destroy").get("destroyed") is True, "The public container did not destroy")
    lab.clean_provider()
    record["destroyed"] = True


def verify_journal(data, process, *, restarted=False):
    entries = read_journal(data)
    cut = journal_match(entries, 0, JOURNAL_RULES["leader-killed"][0], subject=process)
    require(cut is not None, "Docker did not record the exact leader's SIGKILL and exit 137")
    kills = [i for i, entry in enumerate(entries) if entry[:3] == ("container", "kill", process)
             and entry[3].get("signal") in SIGKILL]
    require(len(kills) == 1, "Docker must record one SIGKILL of the exact observed leader")
    starts = [i for i in range(kills[0], len(entries)) if entries[i][:3] == ("container", "start", process)]
    require(len(starts) == int(restarted) and all(i >= cut for i in starts),
            "The Docker journal reports an unexpected voter restart")
    return starts[0] if restarted else kills[0]


def verify_provider_restart(data, controller):
    lifecycle = [
        (kind, attributes.get("exitCode"))
        for kind_type, kind, subject, attributes, _ in read_journal(data)
        if kind_type == "container" and subject == controller and kind in ("start", "die")
    ]
    require(lifecycle == [("start", None), ("die", "0"), ("start", None), ("die", "0")],
            "Docker did not record exactly one retained controller restart and joined shutdown")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("voter-image", "controller-image", "scaffold-image", "colima-profile"):
        parser.add_argument(f"--{name}", required=True)
    for name in ("colima-home", "report", "private"):
        parser.add_argument(f"--{name}", type=Path, required=True)
    cases = parser.add_mutually_exclusive_group()
    cases.add_argument("--leased-websocket", action="store_const", dest="case", const="leased-websocket",
                       help="exercise public leased WebSocket leadership and socket-owner loss")
    cases.add_argument("--leased-generation", action="store_const", dest="case", const="leased-generation",
                       help="exercise live leased WebSocket retirement on replacing start and destroy")
    cases.add_argument("--leased-close", action="store_const", dest="case", const="leased-close",
                       help="exercise exact peer and cell-initiated leased WebSocket closes")
    cases.add_argument("--provider-restart", action="store_const", dest="case", const="provider-restart",
                       help="exercise leased WebSocket loss when the original Docker backend reopens")
    cases.add_argument("--invocation-relays", action="store_const", dest="case", const="invocation-relays",
                       help="exercise public invocation TCP and WebSocket relays across a term change")
    cases.add_argument("--outbound-interception", action="store_const", dest="case", const="outbound",
                       help="exercise public outbound HTTP and HTTPS after loss of the installing voter")
    cases.add_argument("--destroy-recovery", action="store_const", dest="case", const="destroy-recovery",
                       help="prove autonomous deletion of a durably staged binding after voter SIGKILL")
    parser.add_argument("--egress-helper-image", help="immutable offline egress helper image for outbound")
    parser.add_argument("--image-storage", choices=("materialized", "extents"), default=DEPLOYMENT["image"])
    parser.add_argument("--minimum", choices=("quorum", "s3"), default=DEPLOYMENT["minimum"])
    parser.add_argument("--voter-log", default="warn", help="RUST_LOG filter for the voter processes")
    parser.set_defaults(case="fetch")
    args = parser.parse_args()
    if (args.case == "outbound") != (args.egress_helper_image is not None):
        parser.error("--egress-helper-image is required only for --outbound-interception")
    report, private = args.report.resolve(), args.private.resolve()
    platform = None
    created_report = False
    deployment = {**DEPLOYMENT, "image": args.image_storage, "minimum": args.minimum}
    if args.case == "destroy-recovery":
        deployment["container_port_supervision"] = True
    record = {"format": 1, "scope": "diagnostic", "configuration": deployment, "status": "failed",
              "case": args.case, "voter_log": args.voter_log}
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
        digests = preflight(lab, args.voter_image, revision, manifest, voter_only=True)
        digest = controller_digest(lab, args.controller_image, revision, manifest)
        immutable_image(lab, args.scaffold_image)
        if args.egress_helper_image is not None:
            immutable_image(lab, args.egress_helper_image)
        engine_format = "{{.ID}}"
        guest_engine = lab.run(f"docker info --format '{engine_format}'", timeout=10).strip()
        require(guest_engine and guest_engine == lab.docker("info", "--format", engine_format, timeout=10),
                "The guest Engine socket does not match the lab context")
        report.mkdir(mode=0o700, parents=True, exist_ok=False)
        created_report = True
        record.update(source_revision=revision, images={"voter": args.voter_image,
                      "controller": args.controller_image, "scaffold": args.scaffold_image},
                      binaries={**digests, "controller": digest})
        if args.egress_helper_image is not None:
            record["images"]["egress_helper"] = args.egress_helper_image
        guest = allocate_guest_run(lab)
        ident = "port-owner-" + secrets.token_hex(6)
        stage_image(lab, args.voter_image, report, f"{guest}/report", digests, voter_only=True)
        platform = PortLab(lab, args.voter_image, args.controller_image, args.scaffold_image,
                           guest, private, ident, deployment=deployment, helper_image=args.egress_helper_image,
                           allow_reopen=args.case == "provider-restart", voter_log=args.voter_log)
        record["run"] = ident
        processes, _, rustfs = platform.deploy(INITIAL_VOTERS, digests["voter"], ident)
        record.update(voters=processes, rustfs=rustfs)
        record["voter_profiles"] = platform.observe_profile()
        probes = {"fetch": exercise, "leased-websocket": exercise_leased,
                  "leased-generation": exercise_leased_generation,
                  "leased-close": exercise_leased_close,
                  "provider-restart": exercise_provider_restart,
                  "invocation-relays": exercise_invocation_relays, "outbound": exercise_outbound,
                  "destroy-recovery": exercise_destroy_recovery}
        probes[args.case](platform, processes, record)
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
                    cut = record.get("socket_owner_kill", record.get("kill"))
                    killed = cut["slot"] if cut is not None else None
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
                    restarted = "restored" in record
                    first = verify_journal(data, record["kill"]["process"], restarted=restarted)
                    if "socket_owner_kill" in record:
                        second = verify_journal(data, record["socket_owner_kill"]["process"])
                        require(restarted and first < second, "Socket owner died before RF3 was restored")
                if "provider_restart" in record:
                    verify_provider_restart(data, record["provider_restart"]["container"])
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
