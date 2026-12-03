#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""The CG-17 primitive runner's Docker platform, on a dedicated Colima lab.

Each voter runs in its own container with one CPU, 3 GiB and no swap, a
read-only root, a private /tmp, no capabilities, a non-root user and one
bind-mounted disk. Its process record comes from the guest's view of that
container's cgroup. The runner records the execution's Docker events in its
journal, from before the first resource exists, so `check-run --journal` can
refuse a physical fault the Docker daemon did not record.
"""

import hashlib
import io
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import subprocess
import tarfile
import time
from contextlib import nullcontext

from primitive_control import CONTROL_ENV, REQUEST_BYTES, clock_offset, planned_voter, serve_controls
from primitive_lab import (CPU_MILLIS, GIB, INITIAL_VOTERS, MEMORY_BYTES, RESTARTS, TLS, Operator,
                           RunnerError, evidence, free_ports, probe_bucket, redact, require, slot_configuration)

LABEL = "io.cellar.primitive.run"
ROLE = "io.cellar.primitive.role"
SLOT = "io.cellar.primitive.slot"
RUSTFS_IMAGE = ("ghcr.io/rustfs/rustfs@sha256:"
                "bffcab0c9d647aab0055d1c69d340b202d0909966b385932d4ead1aeb7602858")
BINARIES = {"voter": "cellar-primitive-coverage", "cli": "cellar", "test": "native_cell_groups_primitives"}
MANIFEST = "primitive-source.sha256"
CLOCK_DIRECTORY = "/run/cellar-primitive-clock"
CLOCK_SHIM = "/usr/local/lib/cellar-primitive-clock.so"


def docker_process(container, disk, cgroup, limits, voter_sha256):
    """The observation record of one voter container, from its effective limits.

    `limits` holds the container's `cpu.max`, `memory.max` and
    `memory.swap.max`. The voter must have one CPU, 3 GiB and no swap.
    """
    quota, period = limits["cpu.max"].split()
    require(re.fullmatch(r"[0-9a-f]{64}", container) is not None, "Invalid container identity")
    require(quota.isdigit() and period.isdigit() and int(quota) * 1000 // int(period) == CPU_MILLIS
            and limits["memory.max"] == str(MEMORY_BYTES) and limits["memory.swap.max"] == "0",
            f"Effective voter limits differ: {limits}")
    require(cgroup.startswith("/") and container in cgroup, f"Unexpected voter cgroup {cgroup}")
    return {"id": container, "disk": disk, "cgroup": cgroup, "cpu_millis": CPU_MILLIS,
            "memory_bytes": MEMORY_BYTES, "voter_sha256": voter_sha256}


def docker_standby(voter, initial):
    """Reserve an expected cgroup from the initial containers' common layout."""
    layouts = set()
    for record in initial:
        require(record["cgroup"].count(record["id"]) == 1, "Invalid initial cgroup layout")
        left, right = record["cgroup"].split(record["id"])
        layouts.add((left, right))
    require(len(layouts) == 1, "Initial voters use different cgroup layouts")
    left, right = layouts.pop()
    return {**initial[0], "id": voter["container"], "disk": voter["disk"],
            "cgroup": left + voter["container"] + right}


class GuestMailbox:
    """The test's private mailbox inside the guest, polled by the runner."""

    def __init__(self, lab, directory):
        self.lab, self.directory = lab, directory
        self.lab.run(f"mkdir -m 700 {shlex.quote(directory)}", timeout=10)

    def take(self):
        path = shlex.quote(self.directory + "/request.json")
        result = self.lab.run(f"if [ -e {path} ] || [ -L {path} ]; then "
                              f"[ -f {path} ] && [ ! -L {path} ] || exit 1; "
                              f"head -c {REQUEST_BYTES + 1} {path} && rm {path}; fi", timeout=10)
        return result.encode() if result else None

    def answer(self, data):
        temporary = shlex.quote(self.directory + "/response.tmp")
        target = shlex.quote(self.directory + "/response.json")
        self.lab.run(f"umask 077; set -C; cat > {temporary} && mv {temporary} {target}", data, timeout=10)


class Colima:
    """One dedicated Colima profile: its Docker context and its guest shell."""

    def __init__(self, profile, home):
        require(re.fullmatch(r"cellar-multi-raft(?:-[a-z0-9-]+)?", profile) is not None,
                "The lab must be a dedicated cellar-multi-raft Colima profile")
        self.profile, self.home, self.context = profile, Path(home), "colima-" + profile
        require(self.home.is_absolute() and self.home.is_dir(), "An explicit existing Colima home is required")

    def docker(self, *args, environment=None, timeout=600):
        completed = subprocess.run(["docker", "--context", self.context, *args], capture_output=True, text=True,
                                   timeout=timeout, env={**os.environ, **(environment or {})})
        require(completed.returncode == 0, f"docker {args[0]} failed: {completed.stderr.strip()[-600:]}")
        return completed.stdout.strip()

    def guest(self, script, data=None, timeout=900):
        """Run a shell script in the guest.

        The script arrives on standard input, so the secrets it sets never
        appear in a command line. With `data`, the script is the command
        line instead, it must hold no secret, and `data` is its input.
        """
        command = ["colima", "ssh", "--profile", self.profile, "--", "sh"]
        command += ["-s"] if data is None else ["-c", script]
        completed = subprocess.run(command, input=script.encode() if data is None else data, capture_output=True,
                                   timeout=timeout, cwd=Path.home(),
                                   env={**os.environ, "COLIMA_HOME": str(self.home),
                                        "LIMA_HOME": str(self.home / "_lima")})
        return completed.returncode, completed.stdout, completed.stderr

    def run(self, script, data=None, timeout=900):
        code, output, errors = self.guest(script, data, timeout)
        require(code == 0, f"guest command failed ({code}): {errors.decode(errors='replace').strip()[-600:]}")
        return output.decode()

    def push(self, directory, files):
        """Write files under a guest directory, each as {relative path: (bytes, mode)}."""
        buffer = io.BytesIO()
        with tarfile.open(fileobj=buffer, mode="w") as archive:
            for name, (data, mode) in sorted(files.items()):
                info = tarfile.TarInfo(name)
                info.size, info.mode, info.mtime = len(data), mode, int(time.time())
                archive.addfile(info, io.BytesIO(data))
        self.run(f"mkdir -p -m 700 {shlex.quote(directory)} && tar -x -C {shlex.quote(directory)}",
                 buffer.getvalue())

    def pull(self, directory):
        """Every regular file under a guest directory, with its guest-side digest checked."""
        quoted = shlex.quote(directory)
        digests = dict(reversed(line.split("  ", 1)) for line in self.run(
            f"cd {quoted} && find . -type f -exec sha256sum {{}} +").splitlines())
        code, data, errors = self.guest(f"tar -c -C {quoted} .", timeout=900)
        require(code == 0, f"could not copy {directory} from the guest: {errors.decode(errors='replace')[-300:]}")
        files = {}
        with tarfile.open(fileobj=io.BytesIO(data)) as archive:
            for member in archive.getmembers():
                if member.isfile():
                    content = archive.extractfile(member).read()
                    require(hashlib.sha256(content).hexdigest() == digests.get(member.name),
                            f"guest file {member.name} changed in transfer")
                    files[member.name.removeprefix("./")] = content
        return files


class Docker:
    """One execution's constrained voters, RustFS and network on a Colima lab.

    Each voter is a container with one CPU, 3 GiB and no swap, a read-only
    root, a private /tmp, no capabilities, a non-root user and one bind-mounted
    disk. The runner records the execution's Docker events in its journal.
    The test runs in the guest, outside every container, from a mirror of
    the report that it copies back with every digest checked.
    """

    name = "docker"
    PORTS = {"public": 8080, "internal": 8081, "ingress": 8090, "admin": 8091,
             "control": 7001, "data": 7002, "query": 7003}

    def __init__(self, lab, image, guest_root, private, mode, deployment, ident, log="warn"):
        self.lab, self.image, self.private, self.log = lab, image, Path(private), log
        self.mode, self.deployment, self.ident = mode, deployment, ident
        self.root = f"{guest_root}/{ident}"
        self.report = f"{guest_root}/report"
        self.private.mkdir(parents=True)
        self.voters, self.containers, self.restarts, self.events = [], {}, {}, None
        self.operator = None
        self.clock_events = []
        self.secrets = {"token": secrets.token_hex(32), "access": secrets.token_hex(10),
                        "secret": secrets.token_hex(32), "version_key": secrets.token_hex(32)}
        self.labels = ["--label", f"{LABEL}={ident}"]

    def secret_values(self):
        return list(self.secrets.values())

    def keys(self):
        return {"AWS_ACCESS_KEY_ID": self.secrets["access"], "AWS_SECRET_ACCESS_KEY": self.secrets["secret"]}

    def journal(self):
        """Record the execution's Docker events from before its first resource exists."""
        self.journal_path = self.private / "journal.jsonl"
        output = open(self.journal_path, "wb")
        self.events = subprocess.Popen(["docker", "--context", self.lab.context, "events", "--filter",
                                        f"label={LABEL}={self.ident}", "--format", "{{json .}}"],
                                       stdout=output, stderr=subprocess.DEVNULL)
        output.close()
        time.sleep(1)

    def network(self):
        used = set()
        for name in self.lab.docker("network", "ls", "--format", "{{.ID}}").split():
            used.update(re.findall(r"10\.231\.(\d+)\.0/24", self.lab.docker(
                "network", "inspect", "--format", "{{range .IPAM.Config}}{{.Subnet}} {{end}}", name)))
        octet = next(octet for octet in range(1, 255) if str(octet) not in used)
        self.prefix = f"10.231.{octet}"
        self.network_name = f"cprim-{self.ident}"
        self.lab.docker("network", "create", "--driver", "bridge", "--subnet", f"{self.prefix}.0/24",
                        *self.labels, self.network_name)

    def start_rustfs(self):
        port, = free_ports(1)
        name = f"cprim-{self.ident}-rustfs"
        self.containers["rustfs"] = self.lab.docker(
            "run", "--detach", "--name", name, *self.labels, "--label", f"{ROLE}=rustfs",
            "--network", self.network_name, "--ip", f"{self.prefix}.2", "--cpus", "1", "--memory", "2g",
            "--memory-swap", "2g", "--restart", "no", "--publish", f"127.0.0.1:{port}:9000",
            "--env", "RUSTFS_ACCESS_KEY", "--env", "RUSTFS_SECRET_KEY", "--env", "RUSTFS_CONSOLE_ENABLE=false",
            "--env", "RUSTFS_OBS_LOGGER_LEVEL=error", "--mount", f"type=volume,src={name}-objects,dst=/data",
            RUSTFS_IMAGE, "/data",
            environment={"RUSTFS_ACCESS_KEY": self.secrets["access"], "RUSTFS_SECRET_KEY": self.secrets["secret"]})
        # The host reaches RustFS through Colima's loopback forward; voters
        # reach it on the execution's bridge.
        self.bucket = probe_bucket(f"http://127.0.0.1:{port}", self.secrets)
        return {"endpoint": f"http://{self.prefix}.2:9000", "bucket": self.bucket, "prefix": "run"}

    def address(self, slot, port):
        return f"{self.prefix}.{10 + slot}:{self.PORTS[port]}"

    def configure(self, slots, store):
        uid, gid = self.lab.run("id -u && id -g").split()
        self.user = f"{uid}:{gid}"
        voters = [{"slot": slot, "disk": f"{self.root}/slot-{slot}", "identity": {
            "node": secrets.token_hex(16), "disk": secrets.token_hex(16), "process": secrets.token_hex(16),
            "label": f"primitive-{slot}", "control": self.address(slot, "control"),
            "data": self.address(slot, "data"), "query": self.address(slot, "query")}} for slot in range(slots)]
        files = {}
        for voter in voters:
            disk = voter["disk"]
            paths = {"token": f"{disk}/token", "version_key": f"{disk}/version-key", "ca": f"{disk}/ca.der",
                     "certificate": f"{disk}/server.der", "key": f"{disk}/key.der"}
            admin = ({"listen": self.address(0, "admin"), "state": f"{disk}/operator"}
                     if self.mode == "managed" and voter["slot"] == 0 else None)
            config = slot_configuration(voter["slot"], self.mode, self.deployment, paths, store,
                                        self.address(voter["slot"], "ingress"), admin,
                                        [other["identity"] for other in voters])
            prefix = f"slot-{voter['slot']}"
            if self.deployment.get("clock_control"):
                clock = f"clock-{voter['slot']}"
                voter["clock_directory"] = f"{self.root}/{clock}"
                files[f"{clock}/offset-ms"] = (b"0\n", 0o444)
            files[f"{prefix}/config.json"] = (json.dumps(config, indent=2).encode(), 0o600)
            files[f"{prefix}/token"] = ((self.secrets["token"] + "\n").encode(), 0o600)
            files[f"{prefix}/version-key"] = ((self.secrets["version_key"] + "\n").encode(), 0o600)
            for name in ("ca.der", "server.der", "key.der"):
                files[f"{prefix}/{name}"] = ((TLS / name).read_bytes(), 0o600)
        files["secrets/token"] = ((self.secrets["token"] + "\n").encode(), 0o600)
        if self.deployment.get("operator_credentials"):
            for key in ("access", "secret"):
                files[f"secrets/rustfs-{key}"] = ((self.secrets[key] + "\n").encode(), 0o600)
        self.lab.push(self.root, files)
        self.lab.run(f"mkdir -p {' '.join(shlex.quote(voter['disk'] + '/node') for voter in voters)} "
                     f"{shlex.quote(self.root + '/cli')} && chmod 700 {shlex.quote(self.root)}/*")
        self.voters = voters

    def provision(self):
        """Declare the namespaces with the voter's `provision` mode, from the guest."""
        config = shlex.quote(self.voters[0]["disk"] + "/config.json")
        code, output, errors = self.lab.guest(
            f"export CELLAR_PRIMITIVE_COVERAGE={config} AWS_ACCESS_KEY_ID={self.secrets['access']} "
            f"AWS_SECRET_ACCESS_KEY={self.secrets['secret']} AWS_REGION=us-east-1 "
            f"AWS_EC2_METADATA_DISABLED=true RUST_LOG={shlex.quote(self.log)}\n"
            f"exec {shlex.quote(self.report)}/binaries/native/voter provision {shlex.quote(self.root + '/provision')}\n",
            timeout=300)
        (self.private / "provision.log").write_text(redact((output + errors).decode(errors="replace"),
                                                           self.secret_values()))
        require(code == 0, f"provisioning failed ({code}); see {self.private / 'provision.log'}")

    def create(self, voter):
        disk, slot = voter["disk"], voter["slot"]
        environment = {**self.keys(), "AWS_REGION": "us-east-1", "AWS_EC2_METADATA_DISABLED": "true",
                       "CELLAR_PRIMITIVE_COVERAGE": f"{disk}/config.json", "RUST_LOG": self.log,
                       "CELLAR_NODE": voter["identity"]["label"], "CELLAR_TOKIO_THREADS": "2",
                       "CELLAR_SHUTDOWN_TOTAL_MS": "10000", "CELLAR_SHUTDOWN_REPORT_JSON": "1"}
        arguments = ["create", "--name", f"cprim-{self.ident}-slot-{slot}", *self.labels, "--label", f"{ROLE}=voter",
                     "--label", f"{SLOT}={slot}", "--network", self.network_name,
                     "--ip", f"{self.prefix}.{10 + slot}", "--restart", "no", "--cpus", "1",
                     "--memory", str(MEMORY_BYTES), "--memory-swap", str(MEMORY_BYTES), "--cap-drop", "ALL",
                     "--security-opt", "no-new-privileges", "--read-only",
                     "--tmpfs", "/tmp:rw,nosuid,nodev,size=134217728", "--user", self.user,
                     "--log-driver", "local", "--log-opt", "max-size=8m", "--log-opt", "max-file=2",
                     "--mount", f"type=bind,src={disk},dst={disk}"]
        if clock := voter.get("clock_directory"):
            environment.update(LD_PRELOAD=CLOCK_SHIM,
                               CELLAR_PRIMITIVE_CLOCK_FILE=f"{CLOCK_DIRECTORY}/offset-ms")
            arguments += ["--mount", f"type=bind,src={clock},dst={CLOCK_DIRECTORY},readonly"]
        for key in environment:
            arguments += ["--env", key]
        arguments += [self.image, "--data-dir", f"{disk}/node", "--listen", self.address(slot, "public"),
                      "--internal-listen", self.address(slot, "internal"), "--bucket", f"s3://{self.bucket}/run/node",
                      "--endpoint", f"http://{self.prefix}.2:9000", "--region", "us-east-1"]
        voter["container"] = self.lab.docker(*arguments, environment=environment)
        self.containers[f"slot-{slot}"] = voter["container"]

    def wait(self, voter, timeout, ready, restart_exits=True):
        """Wait in the guest until the voter's ingress answers, or answers 200.

        A container that exits first gets a retained restart: `docker start`
        of the same container keeps its identity, disk and cgroup.
        """
        address = self.address(voter["slot"], "ingress")
        script = f'''deadline=$(( $(date +%s) + {int(timeout)} ))
while :; do
  [ "$(docker inspect -f '{{{{.State.Running}}}}' {voter["container"]})" = true ] || {{ echo exited; exit 0; }}
  code=$(curl -s -o /dev/null -w '%{{http_code}}' -H "authorization: Bearer $TOKEN" http://{address}/observe || true)
  if [ "$code" = 200 ] || {{ [ "$code" != 000 ] && [ -z "$READY" ]; }}; then echo "$code"; exit 0; fi
  [ "$(date +%s)" -lt "$deadline" ] || {{ echo timeout; exit 0; }}
  sleep 0.25
done'''
        while True:
            result = self.lab.run(f"TOKEN={self.secrets['token']}\nREADY={'1' if ready else ''}\n{script}\n",
                                  timeout=timeout + 60).strip()
            if result == "exited":
                require(restart_exits, f"Voter slot {voter['slot']} exited after controlled start")
                restarts = self.restarts.get(voter["slot"], 0)
                require(restarts < RESTARTS, f"voter slot {voter['slot']} exited during startup")
                self.restarts[voter["slot"]] = restarts + 1
                self.lab.docker("start", voter["container"])
                continue
            require(result != "timeout", f"voter slot {voter['slot']} did not open its ingress")
            return

    def identity(self, voter, voter_sha256):
        """The slot's process record, from the guest's view of its cgroup."""
        container = voter["container"]
        pid = self.lab.docker("inspect", "--format", "{{.State.Pid}}", container)
        require(int(pid) > 0, "Cannot measure the cgroup of a stopped voter")
        lines = self.lab.run(f'''cgroup=$(sed -n 's/^0:://p' /proc/{int(pid)}/cgroup)
echo "$cgroup"
for name in cpu.max memory.max memory.swap.max memory.current; do echo "$name $(cat /sys/fs/cgroup$cgroup/$name)"; done''').splitlines()
        cgroup, limits = lines[0], dict(line.split(" ", 1) for line in lines[1:])
        voter["limits"] = limits
        return docker_process(container, voter["disk"], cgroup, limits, voter_sha256)

    def execute(self, argv, environment):
        settings = "".join(f"export {key}={shlex.quote(value)}\n" for key, value in environment.items())
        code, output, errors = self.lab.guest(
            settings + f"exec {shlex.quote(self.report)}/binaries/native/cli " + " ".join(map(shlex.quote, argv))
            + "\n", timeout=180)
        return code, output.decode(errors="replace"), errors.decode(errors="replace")

    def put(self, name, data):
        self.lab.push(f"{self.root}/cli", {name: (data, 0o600)})
        return f"{self.root}/cli/{name}"

    def capacity(self, index, revision):
        """The limits this runner read from the voter's cgroup, and that record's digest."""
        voter = self.voters[index]
        record = {"container": voter["container"], "cgroup": voter["process"]["cgroup"], **voter["limits"]}
        quota, period = voter["limits"]["cpu.max"].split()
        body = json.dumps({
            "revision": revision, "cpu_millis": int(quota) * 1000 // int(period),
            "memory_bytes": int(voter["limits"]["memory.max"]),
            "memory_swap_disabled": voter["limits"]["memory.swap.max"] == "0",
            "used_memory_bytes": int(voter["limits"]["memory.current"]), "used_durable_bytes": 64 * 1024 * 1024,
            "evidence_sha256": evidence(record), "evidence_reference": f"docker:{voter['container']}"})
        path = f"{self.root}/cli/capacity-{index}.json"
        self.lab.run(f"TOKEN={self.secrets['token']}\n"
                     f'curl -sf -m 90 --retry 5 --retry-all-errors --retry-delay 2 -o {shlex.quote(path)} '
                     f'-H "authorization: Bearer $TOKEN" '
                     f"-H 'content-type: application/json' --data-binary @- "
                     f"http://{self.address(index, 'ingress')}/capacity <<'BODY'\n{body}\nBODY\n", timeout=120)
        return path

    def deploy(self, slots, voter_sha256, execution, timeout=600):
        require(slots == INITIAL_VOTERS or (slots == INITIAL_VOTERS + 1 and self.mode == "managed"),
                "Docker starts three voters and can reserve one managed standby")
        if slots > INITIAL_VOTERS:
            require_lab_capacity(self.lab, slots)
        self.journal()
        self.network()
        store = self.start_rustfs()
        self.configure(slots, store)
        self.provision()
        for voter in self.voters:
            self.create(voter)
        initial = self.voters[:INITIAL_VOTERS]
        started = time.monotonic()
        for voter in initial:
            self.lab.docker("start", voter["container"])
            self.wait(voter, max(60, timeout - (time.monotonic() - started)), ready=False)
        for voter in initial:
            voter["process"] = self.identity(voter, voter_sha256)
        if self.mode == "managed":
            self.operator = Operator(self.execute, self.put, f"http://{self.address(0, 'admin')}",
                                     self.secrets["token"])
            self.operator.provision([voter["identity"]["node"] for voter in initial], self.capacity,
                                    self.deployment.get("target", "sql"))
        for voter in initial:
            self.wait(voter, max(60, timeout - (time.monotonic() - started)), ready=True)
        # A retained restart keeps the container, disk and cgroup; read the
        # record again in case startup restarted a voter.
        processes = [self.identity(voter, voter_sha256) for voter in initial]
        if slots > INITIAL_VOTERS:
            processes.append(docker_standby(self.voters[INITIAL_VOTERS], processes))
        for voter, process in zip(self.voters, processes):
            voter["plan"] = process
        records = [{"slot": voter["slot"], "role": "voter" if voter["slot"] < INITIAL_VOTERS else "standby",
                    "process": process["id"], "endpoints": {
            "public": f"http://{self.address(voter['slot'], 'public')}",
            "command": f"http://{self.address(voter['slot'], 'ingress')}",
            "observation": f"http://{self.address(voter['slot'], 'ingress')}/observe",
            "peer": self.address(voter["slot"], "internal")}} for voter, process in zip(self.voters, processes)]
        return processes, records, {"container": self.containers["rustfs"], **store}

    def control_error(self, error):
        return redact(str(error), self.secret_values())

    def control_voter(self, action, slot, process, offset_ms=None):
        """Check container ownership before touching physical state."""
        voter = planned_voter(self.voters, slot, process)
        require(re.fullmatch(r"[0-9a-f]{64}", process) is not None and voter["container"] == process,
                "Invalid controlled container identity")
        container, state, raw_labels = self.lab.docker(
            "inspect", "--type", "container", "--format", "{{.Id}} {{.State.Status}} {{json .Config.Labels}}",
            process, timeout=15).split(" ", 2)
        owned = {LABEL: self.ident, ROLE: "voter", SLOT: str(slot)}
        labels = json.loads(raw_labels)
        require(container == process and isinstance(labels, dict)
                and all(labels.get(key) == value for key, value in owned.items()),
                "Controlled container is not an owned voter")
        if action == "clock-offset":
            require(state == "running", f"Slot {slot} is not running")
            clock = voter.get("clock_directory")
            require(clock is not None, f"Slot {slot} has no planned clock control")
            offset = clock_offset(offset_ms)
            require(len(self.clock_events) < 256, "Clock action budget exhausted")
            observed = self.lab.run(f'''set -eu
cd {shlex.quote(clock)}
cat offset-ms
pending=$(mktemp offset.XXXXXX)
trap 'rm -f -- "$pending"' EXIT
printf '%s\n' {offset} > "$pending"
chmod 444 "$pending"
mv -f -- "$pending" offset-ms
cat offset-ms
''', timeout=15).splitlines()
            require(len(observed) == 2 and observed[1] == str(offset), f"Slot {slot} clock offset did not confirm")
            before = clock_offset(int(observed[0]))
            self.clock_events.append({
                "Type": "runner-clock", "Action": "offset",
                "Actor": {"ID": process, "Attributes": {"before": str(before), "after": str(offset)}},
            })
            return {"process": process, "offset_ms": offset}
        require(offset_ms is None, "Only a clock action can set an offset")
        if action == "start":
            require(state in ("created", "exited"), f"Slot {slot} is not stopped")
            if state == "created":
                require(slot == INITIAL_VOTERS and self.operator is not None, "No managed standby was reserved")
            self.lab.docker("start", process, timeout=60)
            record = self.identity(voter, voter["plan"]["voter_sha256"])
            require(record == voter["plan"], f"Slot {slot} started with different effective limits or identity")
            if state == "created":
                return self.admit_standby(voter, record)
            self.wait(voter, 120, ready=False, restart_exits=False)
            return {"process": process}
        if action in ("pause", "resume"):
            pausing = action == "pause"
            expected = "running" if pausing else "paused"
            require(state == expected, f"Slot {slot} is not {expected}")
            # The request can take effect even if the Docker reply is lost.
            # Keep cleanup responsible until we confirm the process thawed.
            voter["may_be_paused"] = True
            self.lab.docker("pause" if pausing else "unpause", process, timeout=30)
            state = self.lab.docker("inspect", "--format", "{{.State.Status}}", process, timeout=15)
            valid = ("paused",) if pausing else ("running", "exited")
            require(state in valid, f"Slot {slot} did not confirm {action}: {state}")
            voter["may_be_paused"] = pausing
            return {"process": process}
        require(state == "running", f"Slot {slot} is not running")
        if action in ("connect", "disconnect"):
            owner = self.lab.docker("network", "inspect", "--format", "{{json .Labels}}",
                                    self.network_name, timeout=15)
            labels = json.loads(owner)
            require(isinstance(labels, dict) and labels.get(LABEL) == self.ident,
                    "Controlled network belongs to another execution")
            address = ["--ip", self.address(slot, "public").split(":")[0]] if action == "connect" else []
            self.lab.docker("network", action, *address, self.network_name, process, timeout=30)
            return {"process": process}
        require(action in ("kill", "stop"), f"Unsupported Docker control action {action}")
        arguments = ("kill", "--signal", "KILL") if action == "kill" else ("stop", "--time", "60")
        self.lab.docker(*arguments, process, timeout=75)
        code = int(self.lab.docker("wait", process, timeout=20))
        require(code == (137 if action == "kill" else 0), f"Slot {slot} exited with {code}")
        return {"process": process, "exit_code": code}

    def admit_standby(self, voter, record):
        slot = voter["slot"]
        require(slot == INITIAL_VOTERS and self.operator is not None, "No managed standby was reserved")
        self.wait(voter, 120, ready=True, restart_exits=False)
        address = self.address(slot, "ingress")
        view = json.loads(self.lab.run(f"TOKEN={self.secrets['token']}\n"
                                       f'curl -sf -m 10 -H "authorization: Bearer $TOKEN" http://{address}/observe',
                                       timeout=20))
        require(view.get("standby") is True and view.get("node") == voter["identity"]["node"]
                and view.get("groups") == [], "The standby did not root its own empty host")
        voter["process"] = record
        self.operator.admit(slot, voter["identity"]["node"], self.capacity)
        path = shlex.quote(f"{self.root}/cli/capacity-{slot}.json")
        capacity = json.loads(self.lab.run(f"cat {path}", timeout=10))
        return {"process": record["id"], "capacity": capacity, "admin": self.operator.admin}

    def run_test(self, report, ident, argv, timeout):
        """Mirror the execution into the guest, run the exact case there and copy it back."""
        directory = report / "executions" / ident
        files = {}
        for path in directory.rglob("*"):
            if path.is_file():
                files[str(path.relative_to(directory))] = (path.read_bytes(), 0o600)
        for path in directory.rglob("artifacts"):
            files[str(path.relative_to(directory)) + "/.keep"] = (b"", 0o600)
        guest = f"{self.report}/executions/{ident}"
        self.lab.push(guest, files)
        self.lab.run(f"find {shlex.quote(guest)} -name .keep -delete")
        control, setting = nullcontext(), ""
        if (len(self.voters) > INITIAL_VOTERS or self.deployment.get("clock_control")
                or self.deployment.get("physical_controls")):
            mailbox = GuestMailbox(self.lab, f"{self.root}/secrets/control")
            control = serve_controls(self, mailbox)
            setting = f"{CONTROL_ENV}={shlex.quote(mailbox.directory)} "
        script = (f"cd {shlex.quote(self.report)} && env CELLAR_PRIMITIVE_PLAN={shlex.quote(guest)}/plan.json "
                  f"CELLAR_PRIMITIVE_REPORT={shlex.quote(self.report)} "
                  f"CELLAR_PRIMITIVE_SECRETS={shlex.quote(self.root)}/secrets RUST_BACKTRACE=1 "
                  + setting
                  + f"timeout --signal=TERM --kill-after=10s {int(timeout)} "
                  + " ".join(map(shlex.quote, argv))
                  + f" < /dev/null > {shlex.quote(self.root)}/logs/output.log"
                  + f" 2> {shlex.quote(self.root)}/logs/stderr.log; echo $?")
        self.lab.run(f"mkdir -p -m 700 {shlex.quote(self.root)}/logs")
        with control:
            code = int(self.lab.run(script, timeout=timeout + 120).strip())
        for name, data in self.lab.pull(guest).items():
            target = directory / name
            if target.exists():
                require(target.read_bytes() == data, f"the test changed the runner's {name}")
            else:
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(data)
        logs = self.lab.pull(f"{self.root}/logs")
        return logs["output.log"], logs["stderr.log"], None if code == 124 else code

    def stop(self):
        """Stop each voter with SIGTERM and record its exit, then remove the execution's resources.

        Every step runs even if an earlier one fails; failures are returned
        beside the exits, and the execution's journal is closed last.
        """
        results, failures = {}, []

        def attempt(step, *args, **options):
            try:
                return step(*args, **options)
            except (RunnerError, OSError, subprocess.SubprocessError) as error:
                failures.append(redact(str(error), self.secret_values()))
                return None

        for voter in self.voters:
            container = voter.get("container")
            results[voter["slot"]] = None
            if container is None:
                continue
            if voter.get("may_be_paused"):
                state = attempt(self.lab.docker, "inspect", "--format", "{{.State.Status}}",
                                container, timeout=15)
                if state == "paused":
                    attempt(self.lab.docker, "unpause", container, timeout=30)
            if attempt(self.lab.docker, "stop", "--time", "60", container,
                                                 timeout=120) is not None:
                code = attempt(self.lab.docker, "inspect", "--format", "{{.State.ExitCode}}", container)
                results[voter["slot"]] = None if code is None else int(code)
        for name, container in self.containers.items():
            logs = attempt(subprocess.run, ["docker", "--context", self.lab.context, "logs", container],
                           capture_output=True, timeout=120)
            if logs is not None:
                (self.private / f"{name}.log").write_text(
                    redact((logs.stdout + logs.stderr).decode(errors="replace"), self.secret_values()))
        if "rustfs" in self.containers:
            attempt(self.lab.docker, "stop", "--time", "30", self.containers["rustfs"], timeout=120)
        for container in self.containers.values():
            attempt(self.lab.docker, "rm", container)
        if getattr(self, "network_name", None):
            attempt(self.lab.docker, "network", "rm", self.network_name)
        if self.events is not None:
            # The daemon delivers the last events shortly after the action.
            time.sleep(2)
            self.events.terminate()
            self.events.wait(30)
            if self.clock_events:
                # Runner readbacks have a distinct type and retain their own
                # order. They do not impersonate events from the Docker daemon.
                with self.journal_path.open("a", encoding="utf-8") as journal:
                    for event in self.clock_events:
                        journal.write(json.dumps(event) + "\n")
        if failures:
            results["teardown"] = failures
        return results


def require_lab_capacity(lab, slots):
    os_type, cgroups, cpus, memory = lab.docker(
        "info", "--format", "{{.OSType}} {{.CgroupVersion}} {{.NCPU}} {{.MemTotal}}").split()
    require(os_type == "linux" and cgroups == "2", "The lab needs Linux with cgroup v2")
    cpu_floor = slots + 2
    memory_floor = slots * MEMORY_BYTES + 2 * GIB + GIB // 2
    require(int(cpus) >= cpu_floor and int(memory) >= memory_floor,
            f"The lab needs {cpu_floor} CPUs and {memory_floor / GIB:g} GiB for {slots} voters, RustFS, the test and the CLI")


def preflight(lab, image, revision, manifest):
    """Check the lab and the image before any resource exists.

    The lab is Linux with cgroup v2 and room for three voters, RustFS, the test
    and the CLI. No other execution's container is live. The image was built
    from this committed source, and its embedded manifest matches it.
    Returns each role's executable digest inside the image.
    """
    require_lab_capacity(lab, INITIAL_VOTERS)
    require(not lab.docker("ps", "-q", "--filter", f"label={LABEL}"), "Another execution's container is live")
    require(re.fullmatch(r"sha256:[0-9a-f]{64}", image) is not None, "Name the image by its immutable ID")
    require(lab.docker("image", "inspect", "--format",
                       '{{index .Config.Labels "org.opencontainers.image.revision"}}', image) == revision,
            "The image was built from another source revision")
    isolated = ("run", "--rm", "--network", "none", "--entrypoint")
    embedded = {}
    for line in lab.docker(*isolated, "cat", image, f"/usr/local/bin/{MANIFEST}").splitlines():
        digest, path = line.split("  ", 1)
        embedded[path] = digest
    require(embedded == manifest, "The image's embedded source manifest differs from this checkout")
    digests = {role: lab.docker(*isolated, "sha256sum", image, f"/usr/local/bin/{name}").split()[0]
               for role, name in BINARIES.items()}
    require(all(re.fullmatch(r"[0-9a-f]{64}", digest) for digest in digests.values()),
            "Invalid executable digest inside the image")
    return digests


def allocate_guest_run(lab):
    """Keep retained disks private to this invocation, including report resumes."""
    home = Path(lab.run('printf %s "$HOME"'))
    require(home.is_absolute(), "The Docker lab needs an absolute guest home")
    parent = home / "cellar-primitive"
    directory = Path(lab.run("set -eu\numask 077\n"
                             f"mkdir -p -- {shlex.quote(str(parent))}\n"
                             f"mktemp -d -- {shlex.quote(str(parent / 'run.XXXXXXXXXX'))}").rstrip("\n"))
    require(directory.parent == parent and re.fullmatch(r"run\.[A-Za-z0-9]{10}", directory.name),
            "The Docker lab returned an invalid run directory")
    return str(directory)


def stage_image(lab, image, report, guest_report, digests):
    """Copy the image's executables under the host report and the guest mirror, checking each digest."""
    directory = report / "binaries" / "native"
    directory.mkdir(parents=True, exist_ok=True)
    helper = lab.docker("create", "--network", "none", "--label", f"{LABEL}=staging", image)
    try:
        for role, name in BINARIES.items():
            target = directory / role
            if not target.exists():
                lab.docker("cp", f"{helper}:/usr/local/bin/{name}", str(target))
                target.chmod(0o755)
            with open(target, "rb") as stream:
                require(hashlib.file_digest(stream, "sha256").hexdigest() == digests[role],
                        f"The report binds a different {role} executable; use a new report")
        quoted = shlex.quote(guest_report)
        lab.run(f"mkdir -p -m 700 {quoted}/binaries/native && " + " && ".join(
            f"docker cp {helper}:/usr/local/bin/{name} {quoted}/binaries/native/{role}"
            for role, name in BINARIES.items()))
        listed = dict(reversed(line.split("  ", 1)) for line in lab.run(
            f"cd {quoted}/binaries/native && sha256sum voter cli test").splitlines())
        require(all(listed[role] == digests[role] for role in BINARIES), "The guest mirror's executables differ")
    finally:
        lab.docker("rm", helper)
    return {**digests, "application": digests["voter"]}
