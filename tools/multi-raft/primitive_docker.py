#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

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
import tempfile
import time
from contextlib import nullcontext

from primitive_control import CONTROL_ENV, REQUEST_BYTES, clock_offset, planned_voter, serve_controls
from primitive_coverage import (
    MAX_PACKAGE_BYTES, MAX_PYTHON_PACKAGE_BYTES, NODE_STORAGE_FILES, PYTHON_STORAGE_FILES,
    V8_STORAGE_FILES,
)
from primitive_lab import (CPU_MILLIS, GIB, INITIAL_VOTERS, MEMORY_BYTES, Operator, RESTARTS, RunnerError, TLS, evidence, free_ports, probe_bucket, redact, require, slot_configuration)

LABEL = "io.cellule.primitive.run"
ROLE = "io.cellule.primitive.role"
SLOT = "io.cellule.primitive.slot"
SLOT_ROLE = "io.cellule.primitive.slot-role"
RUSTFS_IMAGE = ("ghcr.io/rustfs/rustfs@sha256:"
                "bffcab0c9d647aab0055d1c69d340b202d0909966b385932d4ead1aeb7602858")
BINARIES = {"voter": "cellule-primitive-coverage", "cli": "cellule", "test": "native_cell_groups_primitives"}
NODE_BINARIES = {"voter": "cellule-primitive-node-storage", "cli": "cellule", "test": "primitive_node_storage_test"}
NODE_PREFIX = "/opt/cellule/primitive-node"
NODE_APP = f"{NODE_PREFIX}/app"
V8_APP = "/opt/cellule/primitive-v8/app"
V8_BUNDLE = f"{V8_APP}/app.bundle.js"
V8_PACKAGE = "/usr/local/bin/v8-package"
V8_BINARIES = {**NODE_BINARIES, "voter": "cellule-primitive-v8-storage"}
PYTHON_BIN = "/opt/cellule/primitive-python/bin"
PYTHON_APP = "/opt/cellule/primitive-python/app"
PYTHON_INVENTORY = f"{PYTHON_APP}/python-inventory.json"
PYTHON_BINARIES = {**NODE_BINARIES, "voter": "cellule-primitive-python-storage"}
GUEST_BINARIES = {"Node": NODE_BINARIES, "V8": V8_BINARIES, "CPython": PYTHON_BINARIES}
GUEST_FEATURES = {"Node": "javascript", "V8": "javascript", "CPython": "python"}
GUEST_FILES = {"Node": NODE_STORAGE_FILES, "V8": V8_STORAGE_FILES, "CPython": PYTHON_STORAGE_FILES}
GUEST_MOUNTS = {"Node": NODE_APP, "V8": V8_APP, "CPython": PYTHON_APP}
GUEST_BINDING_ENV = {"guest_sql_binding": "CELLULE_PRIMITIVE_GUEST_SQL_BINDING",
                     "guest_queue_binding": "CELLULE_PRIMITIVE_GUEST_QUEUE_BINDING",
                     "guest_named_binding": "CELLULE_PRIMITIVE_GUEST_NAMED_BINDING"}
GUEST_DRIVER = "tools/multi-raft/primitive_node_storage_test.sh"
MANIFEST = "primitive-source.sha256"
SQL_REPLY_LOSS_LABEL = "io.cellule.primitive.qualification-sql-reply-loss"
CLOCK_DIRECTORY = "/run/cellule-primitive-clock"
CLOCK_SHIM = "/usr/local/lib/cellule-primitive-clock.so"
STANDBY_ENTRYPOINT = '''
if [ ! -f "$CELLULE_PRIMITIVE_STANDBY_FLAG" ]; then
    ready="$CELLULE_PRIMITIVE_STANDBY_FLAG.measuring"
    sleep infinity &
    child=$!
    trap 'kill "$child"; wait "$child" 2>/dev/null; rm -f "$ready"; exit 0' TERM INT
    : > "$ready" || exit 1
    wait "$child"
    exit $?
fi
exec "$@"
'''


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
        require(re.fullmatch(r"cellule-multi-raft(?:-[a-z0-9-]+)?", profile) is not None,
                "The lab must be a dedicated cellule-multi-raft Colima profile")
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
    """One execution's constrained voters, RustFS and bridges on a Colima lab.

    Each voter is a container with one CPU, 3 GiB and no swap, a read-only
    root, a private /tmp, no capabilities, a non-root user and one bind-mounted
    disk. The runner records the execution's Docker events in its journal.
    The test runs in the guest, outside every container, from a mirror of
    the report that it copies back with every digest checked.
    """

    name = "docker"
    PORTS = {"public": 8080, "internal": 8081, "ingress": 8090, "admin": 8091,
             "control": 7001, "data": 7002, "query": 7003}

    def __init__(self, lab, image, guest_root, private, mode, deployment, ident, log="warn", *, package_files=None,
                 runtime="Node", binary_dir=None):
        self.lab, self.image, self.private, self.log = lab, image, Path(private), log
        self.mode, self.deployment, self.ident = mode, deployment, ident
        self.feature = deployment.get("feature", "native")
        self.runtime = runtime
        require(runtime in GUEST_FILES, "Unknown guest storage runtime")
        self.guest_binding_probe = any(deployment.get(profile) for profile in GUEST_BINDING_ENV)
        minimum = deployment.get("minimum")
        # The guest voter opens the probe group beside its target's own.
        target = "queue" if deployment.get("guest_queue_binding") else "sql"
        managed_retry = (mode == "managed"
                         and (deployment.get("guest_storage_retry") or self.guest_binding_probe)
                         and deployment.get("target") == target and minimum in {"quorum", "s3"}
                         and deployment.get("image") in {"materialized", "extents"}
                         and deployment.get("occupancy") in {1, 2})
        require(self.feature == "native" or (self.feature == GUEST_FEATURES[runtime]
                                             and (mode == "unmanaged" or managed_retry)
                                             and package_files is not None
                                             and set(package_files) == set(GUEST_FILES[runtime])),
                "Invalid Docker voter feature or guest package")
        self.package_files = package_files
        self.root = f"{guest_root}/{ident}"
        self.report = f"{guest_root}/report"
        self.binary_dir = f"{self.report}/{binary_dir or Path('binaries') / self.feature}"
        self.private.mkdir(parents=True)
        self.voters, self.containers, self.restarts, self.events = [], {}, {}, None
        self.operator = None
        self.clock_events = []
        self.lease_expiry = None
        self.networks = []
        self.secrets = {"token": secrets.token_hex(32), "access": secrets.token_hex(10),
                        "secret": secrets.token_hex(32), "version_key": secrets.token_hex(32)}
        self.labels = ["--label", f"{LABEL}={ident}"]
        self.recovery = None
        self.replacement = None
        if deployment.get("queue_disaster"):
            from primitive_disaster import Recovery
            self.recovery = Recovery(self)
            if self.mode == "managed":
                from primitive_recovery_host import Replacement
                self.replacement = Replacement(self, getattr(self.lab, "replacement", None))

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
        available = [octet for octet in range(1, 255) if str(octet) not in used]
        require(len(available) >= 2, "The Docker lab needs two available execution subnets")
        self.prefix, self.storage_prefix = (f"10.231.{octet}" for octet in available[:2])
        self.network_name = f"cprim-{self.ident}"
        self.storage_network = f"{self.network_name}-objects"
        self.lab.docker("network", "create", "--driver", "bridge", "--subnet", f"{self.prefix}.0/24",
                        *self.labels, self.network_name)
        self.networks.append(self.network_name)
        self.lab.docker("network", "create", "--driver", "bridge", "--internal",
                        "--subnet", f"{self.storage_prefix}.0/24", *self.labels, self.storage_network)
        self.networks.append(self.storage_network)

    def storage_endpoint(self):
        if getattr(self, "remote_store", None):
            return self.remote_store
        return f"http://{self.storage_prefix}.2:9000"

    def attachments(self, suffix):
        return ["--network", f"name={self.network_name},ip={self.prefix}.{suffix}",
                "--network", f"name={self.storage_network},ip={self.storage_prefix}.{suffix}"]

    def start_rustfs(self):
        port, = free_ports(1)
        self.store_port = port
        name = f"cprim-{self.ident}-rustfs"
        self.containers["rustfs"] = self.lab.docker(
            "run", "--detach", "--name", name, *self.labels, "--label", f"{ROLE}=rustfs",
            *self.attachments(2), "--cpus", "1", "--memory", "2g",
            "--memory-swap", "2g", "--restart", "no", "--publish", f"127.0.0.1:{port}:9000",
            "--env", "RUSTFS_ACCESS_KEY", "--env", "RUSTFS_SECRET_KEY", "--env", "RUSTFS_CONSOLE_ENABLE=false",
            "--env", "RUSTFS_OBS_LOGGER_LEVEL=error", "--mount", f"type=volume,src={name}-objects,dst=/data",
            RUSTFS_IMAGE, "/data",
            environment={"RUSTFS_ACCESS_KEY": self.secrets["access"], "RUSTFS_SECRET_KEY": self.secrets["secret"]})
        # The host reaches RustFS through Colima's loopback forward. A voter
        # keeps its internal storage interface when its Raft bridge is detached.
        self.bucket = probe_bucket(f"http://127.0.0.1:{port}", self.secrets)
        return {"endpoint": self.storage_endpoint(), "bucket": self.bucket, "prefix": "run"}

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
            if self.recovery:
                self.recovery.configure(config, voter["slot"], voters)
            if self.deployment.get("queue_movement"):
                config["queue_movement"] = True
            if self.deployment.get("queue_archive"):
                config["queue_archive"] = True
            if self.deployment.get("case12"):
                config["case12_peer"] = f"{self.prefix}.1"
            prefix = f"slot-{voter['slot']}"
            if self.deployment.get("clock_control"):
                clock = f"clock-{voter['slot']}"
                voter["clock_directory"] = f"{self.root}/{clock}"
                files[f"{clock}/offset-ms"] = (b"0\n", 0o444)
            voter["configuration"] = config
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
        if self.replacement:
            self.replacement.stage(files, voters)

    def provision(self):
        """Declare the namespaces with the voter's `provision` mode, from the guest."""
        if self.feature != "native":
            self.provision_guest()
            return
        config = shlex.quote(self.voters[0]["disk"] + "/config.json")
        code, output, errors = self.lab.guest(
            f"export CELLULE_PRIMITIVE_COVERAGE={config} AWS_ACCESS_KEY_ID={self.secrets['access']} "
            f"AWS_SECRET_ACCESS_KEY={self.secrets['secret']} AWS_REGION=us-east-1 "
            f"AWS_EC2_METADATA_DISABLED=true RUST_LOG={shlex.quote(self.log)}\n"
            f"exec {shlex.quote(self.binary_dir + '/voter')} provision {shlex.quote(self.root + '/provision')}\n",
            timeout=300)
        (self.private / "provision.log").write_text(redact((output + errors).decode(errors="replace"),
                                                           self.secret_values()))
        require(code == 0, f"provisioning failed ({code}); see {self.private / 'provision.log'}")

    def voter_executable(self):
        binary_root, binaries = image_binaries(self.feature, self.runtime)
        return f"{binary_root}/{binaries['voter']}"

    def guest_application(self, environment):
        for profile, variable in GUEST_BINDING_ENV.items():
            if self.deployment.get(profile):
                environment[variable] = "1"
        if self.deployment.get("guest_alarm_probe"):
            environment["CELLULE_PRIMITIVE_GUEST_ALARM"] = "1"
        if self.deployment.get("guest_admission_probe"):
            environment["CELLULE_PRIMITIVE_GUEST_ADMISSION_PROBE"] = "1"
        if self.runtime == "V8":
            environment["CELLULE_PRIMITIVE_JAVASCRIPT_BUNDLE"] = V8_BUNDLE
        elif self.runtime == "CPython":
            environment["CELLULE_PRIMITIVE_PYTHON_INVENTORY_SHA256"] = self.python_inventory_digest()
        mount = f"type=bind,src={self.root}/application,dst={GUEST_MOUNTS[self.runtime]},readonly"
        return ["--mount", mount]

    def python_inventory_digest(self):
        return hashlib.sha256(self.package_files["python-inventory.json"]).hexdigest()

    def provision_guest(self):
        """Load the same mounted package in the one-shot namespace provisioner."""
        self.lab.push(f"{self.root}/application",
                      {name: (data, 0o644) for name, data in self.package_files.items()})
        directory = f"{self.root}/provision"
        self.lab.run(f"mkdir -m 700 {shlex.quote(directory)}")
        slot = self.voters[0]["disk"]
        environment = {**self.keys(), "AWS_REGION": "us-east-1", "AWS_EC2_METADATA_DISABLED": "true",
                       "CELLULE_PRIMITIVE_COVERAGE": f"{slot}/config.json", "RUST_LOG": self.log}
        application = self.guest_application(environment)
        env_options = [option for key in environment for option in ("--env", key)]
        container = self.lab.docker(
            "create", "--name", f"cprim-{self.ident}-provision", *self.labels, "--label", f"{ROLE}=provisioner",
            *self.attachments(9), "--user", self.user, "--read-only", "--cap-drop", "ALL",
            "--security-opt", "no-new-privileges", "--tmpfs", "/tmp:rw,nosuid,nodev,size=134217728",
            "--mount", f"type=bind,src={slot},dst={slot},readonly",
            "--mount", f"type=bind,src={directory},dst=/provision",
            *application, "--entrypoint", self.voter_executable(), *env_options,
            self.image, "provision", "/provision", environment=environment)
        self.containers["provisioner"] = container
        self.lab.docker("start", "--attach", container, timeout=300)
        status = self.lab.docker("inspect", "--format", "{{.State.Status}} {{.State.ExitCode}}", container)
        require(status == "exited 0", f"{self.runtime} namespace provisioning did not exit successfully")

    def create(self, voter):
        disk, slot = voter["disk"], voter["slot"]
        environment = {**self.keys(), "AWS_REGION": "us-east-1", "AWS_EC2_METADATA_DISABLED": "true",
                       "CELLULE_PRIMITIVE_COVERAGE": f"{disk}/config.json", "RUST_LOG": self.log,
                       "CELLULE_NODE": voter["identity"]["label"], "CELLULE_TOKIO_THREADS": "2",
                       "CELLULE_SHUTDOWN_TOTAL_MS": "10000", "CELLULE_SHUTDOWN_REPORT_JSON": "1"}
        role = voter.get("role", "voter")
        arguments = ["create", "--name", f"cprim-{self.ident}-slot-{slot}", *self.labels, "--label", f"{ROLE}=voter",
                     "--label", f"io.cellule.primitive.slot={slot}", *self.attachments(10 + slot),
                     "--restart", "no", "--cpus", "1",
                     "--memory", str(MEMORY_BYTES), "--memory-swap", str(MEMORY_BYTES), "--cap-drop", "ALL",
                     "--security-opt", "no-new-privileges", "--read-only",
                     "--tmpfs", "/tmp:rw,nosuid,nodev,size=134217728", "--user", self.user,
                     "--log-driver", "local", "--log-opt", "max-size=8m", "--log-opt", "max-file=2",
                     "--mount", f"type=bind,src={disk},dst={disk}"]
        if clock := voter.get("clock_directory"):
            environment.update(LD_PRELOAD=CLOCK_SHIM,
                               CELLULE_PRIMITIVE_CLOCK_FILE=f"{CLOCK_DIRECTORY}/offset-ms")
            arguments += ["--mount", f"type=bind,src={clock},dst={CLOCK_DIRECTORY},readonly"]
        arguments += ["--label", f"{SLOT_ROLE}={role}"]
        if role == "standby":
            environment["CELLULE_PRIMITIVE_STANDBY_FLAG"] = f"{disk}/start-voter"
            arguments += ["--entrypoint", "/bin/sh"]
        elif self.feature != "native":
            arguments += ["--entrypoint", self.voter_executable()]
        if self.feature != "native":
            arguments += self.guest_application(environment)
        for key in environment:
            arguments += ["--env", key]
        arguments.append(self.image)
        if role == "standby":
            arguments += ["-c", STANDBY_ENTRYPOINT, "cellule-primitive-standby", self.voter_executable()]
        arguments += ["--data-dir", f"{disk}/node", "--listen", self.address(slot, "public"),
                      "--internal-listen", self.address(slot, "internal"), "--bucket", f"s3://{self.bucket}/run/node",
                      "--endpoint", self.storage_endpoint(), "--region", "us-east-1"]
        if self.recovery and (slot < INITIAL_VOTERS or self.mode == "managed"):
            voter["container"] = self.recovery.create(voter, arguments, environment)
        else:
            voter["container"] = self.lab.docker(*arguments, environment=environment)
        self.containers[f"slot-{slot}"] = voter["container"]

    def probe(self, voter, timeout, ready):
        """Wait for ingress in the guest, or sample once when timeout is zero."""
        # The binding diagnostics derive their exact first child from a fresh source.
        # Reading the public counter here would enroll that same named cell.
        standby = voter.get("role") == "standby"
        if (self.feature != "native" and not standby and not self.guest_binding_probe
                and (ready or self.mode == "unmanaged")):
            url = f"http://{self.address(voter['slot'], 'public')}/cells/one"
            curl_limit = "--noproxy '*' --max-time 2 "
        else:
            url = f"http://{self.address(voter['slot'], 'ingress')}/observe"
            curl_limit = "--noproxy '*' --max-time 2 " if standby else ""
        activation = ""
        if ready and self.deployment.get("target") == "events":
            # /observe can answer while the public listener is still gated on
            # initial activation. A failed activation closes the Raft service.
            health = f"http://{self.address(voter['slot'], 'public')}/.well-known/cellule/health"
            curl_limit = "--noproxy '*' --max-time 2 "
            activation = f'''if [ "$code" = 200 ]; then
    code=$(curl {curl_limit}-s -o /dev/null -w '%{{http_code}}' {health} || true)
  fi'''
        script = f'''deadline=$(( $(date +%s) + {int(timeout)} ))
while :; do
  [ "$(docker inspect -f '{{{{.State.Running}}}}' {voter["container"]})" = true ] || {{ echo exited; exit 0; }}
  code=$(curl {curl_limit}-s -o /dev/null -w '%{{http_code}}' -H "authorization: Bearer $TOKEN" {url} || true)
  {activation}
  if [ "$code" = 200 ] || {{ [ "$code" != 000 ] && [ -z "$READY" ]; }}; then echo "$code"; exit 0; fi
  [ "$(date +%s)" -lt "$deadline" ] || {{ echo timeout; exit 0; }}
  sleep 0.25
done'''
        return self.lab.run(f"TOKEN={self.secrets['token']}\nREADY={'1' if ready else ''}\n{script}\n",
                            timeout=timeout + 60).strip()

    def start_container(self, voter):
        container = voter["container"]
        if self.recovery and (voter["slot"] < INITIAL_VOTERS or self.mode == "managed"):
            self.recovery.launcher.restart(container, lambda: self.lab.docker("start", container))
        else:
            self.lab.docker("start", container)

    def restart_voter(self, voter):
        """Retain the container, disk and identity across a bounded startup retry."""
        slot = voter["slot"]
        restarts = self.restarts.get(slot, 0)
        require(restarts < RESTARTS, f"voter slot {slot} exited during startup")
        self.restarts[slot] = restarts + 1
        self.start_container(voter)

    def wait(self, voter, timeout, ready, restart_exits=True):
        while True:
            result = self.probe(voter, timeout, ready)
            if result == "exited":
                require(restart_exits, f"Voter slot {voter['slot']} exited after controlled start")
                self.restart_voter(voter)
                continue
            require(result != "timeout", f"voter slot {voter['slot']} did not open its ingress")
            return

    def wait_events(self, voters, deadline):
        """An activating voter needs its peers. Sample the whole initial roster before recovery."""
        while True:
            states = {v["slot"]: self.probe(v, 0, ready=True) for v in voters}
            pending = [slot for slot, state in states.items() if state != "200"]
            require(time.monotonic() < deadline, f"events voters did not become ready: {pending}")
            if not pending:
                return
            exited = [v for v in voters if states[v["slot"]] == "exited"]
            for voter in exited:
                slot = voter["slot"]
                require(self.restarts.get(slot, 0) < RESTARTS, f"voter slot {slot} exited during startup")

            # A voter can close Raft on activation failure but remain alive
            # joining the host. Its two peers then fail boot inspection. Only
            # recycle that unready survivor if both peers already restarted,
            # another boot failed and no voter is ready. Never touch standbys.
            original = [v for v in voters if v["slot"] not in self.restarts]
            if (len(pending) == INITIAL_VOTERS and exited and len(original) == 1
                    and states[original[0]["slot"]] == "timeout"):
                survivor = original[0]
                require(deadline - time.monotonic() >= 75, "insufficient startup time for retained stop")
                self.lab.docker("stop", "--time", "60", survivor["container"], timeout=75)
                require(time.monotonic() < deadline, "events startup expired during retained stop")
                self.restart_voter(survivor)
            for voter in exited:
                self.restart_voter(voter)
            time.sleep(0.25)

    def identity(self, voter, voter_sha256, *, measuring=False, retained_boot=False):
        """The slot's process record, from the guest's view of its cgroup."""
        container = voter["container"]
        pid = self.lab.docker("inspect", "--format", "{{.State.Pid}}", container)
        require(pid.isdigit() and int(pid) > 0, f"slot {voter['slot']} has no live container process")
        if self.feature != "native":
            # The unarmed standby only runs the measurement shell. Verify the
            # packaged daemon there and its live PID after the controlled start.
            executable = self.voter_executable() if measuring else "/proc/1/exe"
            actual = self.lab.docker("exec", container, "sha256sum", executable)
            stage = "Packaged" if measuring else "Running"
            require(actual == f"{voter_sha256}  {executable}",
                    f"{stage} {self.runtime} voter executable differs from the staged digest")
            if self.runtime == "V8":
                digest = hashlib.sha256(self.package_files["app.bundle.js"]).hexdigest()
                actual_bundle = self.lab.docker("exec", container, "sha256sum", V8_BUNDLE)
                require(actual_bundle == f"{digest}  {V8_BUNDLE}", "Running V8 bundle differs from the staged digest")
            elif self.runtime == "CPython":
                actual_inventory = self.lab.docker("exec", container, "sha256sum", PYTHON_INVENTORY)
                require(actual_inventory == f"{self.python_inventory_digest()}  {PYTHON_INVENTORY}",
                        "Running CPython inventory differs from the staged digest")
        script = fr'''set -eu
cgroup=$(sed -n 's/^0:://p' /proc/{int(pid)}/cgroup)
printf '%s\n' "$cgroup"
for name in cpu.max memory.max memory.swap.max memory.current; do
    value=$(cat "/sys/fs/cgroup$cgroup/$name")
    printf '%s %s\n' "$name" "$value"
done'''
        measure_disk = retained_boot or (voter.get("role") == "standby" and not measuring)
        if measure_disk:
            script += f"\ndu --summarize --one-file-system --block-size=1 -- {shlex.quote(voter['disk'])}"
        lines = self.lab.run(script, timeout=30 if measure_disk else 900).splitlines()
        require(len(lines) == (6 if measure_disk else 5), f"Invalid slot {voter['slot']} resource measurement")
        if measure_disk:
            used, _, disk = lines.pop().partition("\t")
            require(used.isdigit() and disk == voter["disk"], "Invalid voter disk measurement")
            require(self.lab.docker("inspect", "--format", "{{.State.Pid}}", container, timeout=15) == pid,
                    "Voter process changed during capacity measurement")
            voter["used_durable_bytes"] = int(used)
        cgroup, limits = lines[0], dict(line.split(" ", 1) for line in lines[1:])
        voter["limits"] = limits
        return docker_process(container, voter["disk"], cgroup, limits, voter_sha256)

    def execute(self, argv, environment):
        settings = "".join(f"export {key}={shlex.quote(value)}\n" for key, value in environment.items())
        code, output, errors = self.lab.guest(
            settings + f"exec {shlex.quote(self.binary_dir + '/cli')} " + " ".join(map(shlex.quote, argv))
            + "\n", timeout=180)
        return code, output.decode(errors="replace"), errors.decode(errors="replace")

    def put(self, name, data):
        self.lab.push(f"{self.root}/cli", {name: (data, 0o600)})
        return f"{self.root}/cli/{name}"

    def capacity(self, index, revision):
        """The limits this runner read from the voter's cgroup, and that record's digest."""
        voter = self.voters[index]
        record = {"container": voter["container"], "cgroup": voter["process"]["cgroup"], **voter["limits"]}
        used_durable_bytes = 64 * 1024 * 1024
        if voter.get("role") == "standby" or "used_durable_bytes" in voter:
            used_durable_bytes = voter.get("used_durable_bytes")
            require(type(used_durable_bytes) is int, "Voter disk capacity was not measured")
            record.update(disk=voter["disk"], used_durable_bytes=used_durable_bytes)
        quota, period = voter["limits"]["cpu.max"].split()
        body = json.dumps({
            "revision": revision, "cpu_millis": int(quota) * 1000 // int(period),
            "memory_bytes": int(voter["limits"]["memory.max"]),
            "memory_swap_disabled": voter["limits"]["memory.swap.max"] == "0",
            "used_memory_bytes": int(voter["limits"]["memory.current"]), "used_durable_bytes": used_durable_bytes,
            "evidence_sha256": evidence(record), "evidence_reference": f"docker:{voter['container']}"})
        suffix = "-retained" if voter.get("role") == "voter" and "used_durable_bytes" in voter else ""
        path = f"{self.root}/cli/capacity-{index}{suffix}.json"
        self.lab.run(f"TOKEN={self.secrets['token']}\n"
                     f'curl -sf -m 90 --retry 5 --retry-all-errors --retry-delay 2 -o {shlex.quote(path)} '
                     f'-H "authorization: Bearer $TOKEN" '
                     f"-H 'content-type: application/json' --data-binary @- "
                     f"http://{self.address(index, 'ingress')}/capacity <<'BODY'\n{body}\nBODY\n", timeout=120)
        return path

    def observe_standby(self, voter, voter_sha256):
        """Measure the container before arming its daemon for a later Docker start."""
        require(voter.get("role") == "standby" and (voter["slot"] == INITIAL_VOTERS or self.recovery and voter["slot"] in (4, 5)),
                "Only a planned standby can enter standby measurement")
        container = voter["container"]
        flag = shlex.quote(f"{voter['disk']}/start-voter")
        ready = shlex.quote(f"{voter['disk']}/start-voter.measuring")
        self.lab.run(f"test ! -e {flag} && test ! -e {ready}")
        self.start_container(voter)
        try:
            self.lab.run(f'''deadline=$(( $(date +%s) + 10 ))
while [ ! -f {ready} ]; do
    [ "$(date +%s)" -lt "$deadline" ] || exit 1
    sleep 0.1
done''', timeout=20)
            process = self.identity(voter, voter_sha256, measuring=True)
        finally:
            self.lab.docker("stop", "--time", "5", container)
        require(self.lab.docker("inspect", "--format", "{{.State.Running}} {{.State.ExitCode}}",
                                container) == "false 0",
                f"standby slot {voter['slot']} did not join after measurement")
        self.lab.run(f"test ! -e {ready} && umask 077 && touch {flag}")
        return process

    def ordinary_queue(self, voter_sha256):
        """One measured native process hosts the owner and optional Fleet witness."""
        self.journal()
        self.network()
        store = self.start_rustfs()
        disk = f"{self.root}/secrets/ordinary"
        uid, gid = self.lab.run("id -u && id -g").split()
        self.lab.run(f"mkdir -p -m 700 {shlex.quote(disk)}/tmp")
        environment = {"CELLULE_QUEUE_BACKEND": self.deployment["backend"], "CELLULE_QUEUE_RUSTFS": "127.0.0.1:9000",
                       "CELLULE_QUEUE_ACCESS": self.secrets["access"], "CELLULE_QUEUE_SECRET": self.secrets["secret"],
                       "CELLULE_QUEUE_BUCKET": self.bucket, "TMPDIR": "/data/tmp"}
        # Share only the disposable store's network namespace. The node
        # harness requires loopback and never accepts an external endpoint.
        binary = "/usr/local/bin/native_node"
        container = self.lab.docker(
            "run", "--detach", "--name", f"cprim-{self.ident}-ordinary", *self.labels,
            "--label", f"{ROLE}=voter", "--label", f"{SLOT}=0", "--label", f"{SLOT_ROLE}=ordinary",
            "--network", f"container:{self.containers['rustfs']}", "--restart", "no", "--cpus", "1",
            "--memory", str(MEMORY_BYTES), "--memory-swap", str(MEMORY_BYTES), "--cap-drop", "ALL",
            "--security-opt", "no-new-privileges", "--read-only", "--user", f"{uid}:{gid}",
            "--mount", f"type=bind,src={disk},dst=/data", "--entrypoint", binary,
            *(arg for key in environment for arg in ("--env", key)), self.image,
            "node_cell_queue::ordinary_deployment", "--exact", "--ignored", "--test-threads=1",
            environment=environment)
        self.containers["ordinary"] = container
        voter = {"slot": 0, "disk": disk, "container": container, "role": "ordinary"}
        self.voters.append(voter)
        require(self.lab.docker("exec", container, "sha256sum", "/proc/1/exe") == f"{voter_sha256}  /proc/1/exe",
                "Running ordinary node differs from the staged executable")
        process = self.identity(voter, voter_sha256)
        endpoints = {"public": "", "command": "request", "observation": "response", "peer": ""}
        slot = {"slot": 0, "role": "ordinary", "process": container, "endpoints": endpoints}
        return [process], [slot], {"container": self.containers["rustfs"], **store,
                                  "endpoint": "http://127.0.0.1:9000", "prefix": ""}

    def deploy(self, slots, voter_sha256, execution, timeout=600, *, initial_voters=3):
        if self.mode == "ordinary":
            require(slots == 1 and self.deployment.get("backend") in ("fleet", "bucket")
                    and self.deployment.get("target") == "events", "Invalid ordinary queue slot")
            return self.ordinary_queue(voter_sha256)

        require(initial_voters == 3 and (slots == 6 if self.recovery else slots in (3, 4)), "Invalid standby count")
        require(slots == initial_voters or self.recovery or self.mode == "managed" or self.unmanaged_standby(),
                "A fourth voter requires a managed standby or a static replacement plan")
        if slots > initial_voters and self.feature != "native":
            require_lab_capacity(self.lab, slots)
        self.journal()
        self.network()
        store = self.start_rustfs()
        self.configure(slots, store)
        self.provision()
        if self.recovery and self.mode == "managed":
            self.recovery.declare()
        initial = self.voters[:initial_voters]
        standby = self.voters[initial_voters:]
        for voter in initial:
            voter["role"] = "voter"
        for voter in standby:
            voter["role"] = "standby"
        target = self.replacement.target if self.replacement else self
        for voter in initial:
            self.create(voter)
        for voter in standby:
            target.create(voter)
            voter["voter_sha256"] = voter_sha256
            voter["process"] = target.observe_standby(voter, voter_sha256)
        started = time.monotonic()
        events = self.deployment.get("target") == "events"
        # Managed boots serialize fleet catalog updates. A fixed roster
        # needs all its peers running before activation can make progress.
        observe_boot = self.mode == "managed" or (self.feature == "native" and not events)
        for voter in initial:
            self.start_container(voter)
            if observe_boot:
                self.wait(voter, max(60, timeout - (time.monotonic() - started)), ready=False)
        if observe_boot:
            for voter in initial:
                voter["process"] = self.identity(voter, voter_sha256)
        admitted_restarts = self.restarts.copy()
        if self.mode == "managed":
            self.operator = Operator(self.execute, self.put, f"http://{self.address(0, 'admin')}",
                                     self.secrets["token"])
            self.operator.provision([voter["identity"]["node"] for voter in initial], self.capacity,
                                    self.deployment.get("target", "sql"))
        compiled_guest = self.deployment.get("guest_storage_retry") or self.guest_binding_probe
        if events:
            self.wait_events(initial, started + timeout)
        elif self.feature == "native" or self.runtime != "Node" or compiled_guest:
            for voter in initial:
                self.wait(voter, max(60, timeout - (time.monotonic() - started)), ready=True)
        # Retained activation restarts preserve container identity but invalidate
        # the boot-bound proof needed to reserve split and merge children.
        for voter in initial:
            slot = voter["slot"]
            if (self.mode == "managed" and self.deployment.get("queue_movement")
                    and self.restarts.get(slot, 0) > admitted_restarts.get(slot, 0)):
                voter["process"] = self.identity(voter, voter_sha256, retained_boot=True)
                self.operator.admit(slot, voter["identity"]["node"], self.capacity, retained_boot=True)
            else:
                voter["process"] = self.identity(voter, voter_sha256)
        processes = [voter["process"] for voter in self.voters]
        records = []
        native_command = self.feature == "native" or bool(standby)
        for voter, process in zip(self.voters, processes):
            voter["plan"] = process
            slot = voter["slot"]
            public = f"http://{self.address(slot, 'public')}"
            command = f"http://{self.address(slot, 'ingress')}" if native_command else public
            if self.feature == "native" or compiled_guest:
                observation = f"http://{self.address(slot, 'ingress')}/observe"
            else:
                observation = f"{public}/cells/one"
            records.append({"slot": slot, "role": voter["role"], "process": process["id"], "endpoints": {
                "public": public, "command": command, "observation": observation,
                "peer": self.address(slot, "internal")}})
        if self.mode == "managed":
            records[0]["endpoints"]["admin"] = f"http://{self.address(0, 'admin')}"
        if self.replacement:
            for record in records[3:]:
                i = record["slot"]
                ingress = self.replacement.endpoint(i, "ingress")
                record["endpoints"].update(public=self.replacement.endpoint(i, "public"),
                                           command=ingress, observation=ingress + "/observe")
        return processes, records, {"container": self.containers["rustfs"], **store}

    def control_error(self, error):
        return redact(str(error), self.secret_values())

    def clock_offset_voters(self, process, offset):
        """Retime the original three voters in one guest operation."""
        voters = self.voters[:INITIAL_VOTERS]
        require(len(voters) == INITIAL_VOTERS and process in {voter["container"] for voter in voters},
                "A coordinated clock action requires the original voters")
        containers, directories = [], []
        for slot, voter in enumerate(voters):
            container = voter["container"]
            clock = voter.get("clock_directory")
            require(voter["slot"] == slot and voter["plan"]["id"] == container
                    and re.fullmatch(r"[0-9a-f]{64}", container) and clock is not None,
                    f"Slot {slot} has no planned clock control")
            containers.append(container)
            directories.append(clock)
        require(len(set(containers)) == len(set(directories)) == INITIAL_VOTERS,
                "Clock voters must have distinct containers and clock files")
        require(len(self.clock_events) + INITIAL_VOTERS <= 256, "Clock action budget exhausted")
        rows = self.lab.docker(
            "inspect", "--type", "container", "--format", "{{.Id}} {{.State.Status}} {{json .Config.Labels}}",
            *containers, timeout=15).splitlines()
        require(len(rows) == len(containers), "Clock voter inspection is incomplete")
        for slot, (expected, row) in enumerate(zip(containers, rows)):
            container, state, raw_labels = row.split(" ", 2)
            labels = json.loads(raw_labels)
            owned = {LABEL: self.ident, ROLE: "voter", SLOT: str(slot)}
            require(container == expected and state == "running" and isinstance(labels, dict)
                    and all(labels.get(key) == value for key, value in owned.items()),
                    f"Slot {slot} is not an owned running voter")
        # Stage and validate every file before replacing any live offset.
        # Each rename is atomic for that voter. An I/O error during replacement
        # fails the action without claiming success or issuing another write.
        paths = " ".join(shlex.quote(directory) for directory in directories)
        observed = self.lab.run(f'''set -eu
set -- {paths}
for clock do
    [ ! -e "$clock/offset.batch" ] && [ ! -L "$clock/offset.batch" ] || exit 1
    old=$(cat "$clock/offset-ms")
    [ "$old" -ge -86400000 ] && [ "$old" -le 86400000 ] || exit 1
    printf '%s\n' "$old"
done
cleanup() {{
    for clock do rm -f -- "$clock/offset.batch"; done
}}
trap 'cleanup "$@"' EXIT
for clock do
    (set -C; printf '%s\n' {offset} > "$clock/offset.batch")
    chmod 444 "$clock/offset.batch"
done
for clock do mv -f -- "$clock/offset.batch" "$clock/offset-ms"; done
for clock do cat "$clock/offset-ms"; done
''', timeout=15).splitlines()
        require(len(observed) == 2 * INITIAL_VOTERS
                and all(value == str(offset) for value in observed[INITIAL_VOTERS:]),
                "Voter clock offsets did not confirm")
        confirmed = time.time_ns()
        for container, before in zip(containers, observed[:INITIAL_VOTERS]):
            self.record_clock_offset(container, clock_offset(int(before)), offset, confirmed)
        return {"process": process, "offset_ms": offset}

    def record_clock_offset(self, process, before, after, confirmed):
        self.clock_events.append({
            "Type": "runner-clock", "Action": "offset",
            "Actor": {"ID": process, "Attributes": {"before": str(before), "after": str(after)}},
            "timeNano": confirmed,
        })

    def control_voter(self, action, slot, process, offset_ms=None, selection=None):
        """Check container ownership before touching physical state."""
        voter = planned_voter(self.voters, slot, process)
        require(re.fullmatch(r"[0-9a-f]{64}", process) is not None and voter["container"] == process,
                "Invalid controlled container identity")
        require((action == "redeploy") == (selection is not None), "Only a redeploy selects a deployment")
        if self.recovery:
            require(action == "recover" and slot == 0, "Only the loss controller may act")
            return self.recovery.restore(process)
        if action == "redeploy":
            return self.redeploy(voter, selection)
        if action == "clock-offset-voters":
            return self.clock_offset_voters(process, clock_offset(offset_ms))
        container, state, raw_labels = self.lab.docker(
            "inspect", "--type", "container", "--format", "{{.Id}} {{.State.Status}} {{json .Config.Labels}}",
            process, timeout=15).split(" ", 2)
        owned = {LABEL: self.ident, ROLE: "voter", SLOT: str(slot)}
        standby = voter.get("role") == "standby"
        if standby:
            owned[SLOT_ROLE] = "standby"
        labels = json.loads(raw_labels)
        require(container == process and isinstance(labels, dict)
                and all(labels.get(key) == value for key, value in owned.items()),
                "Controlled container is not an owned voter")
        if action == "clock-offset":
            paused_probe = (state == "paused" and self.deployment.get("lease_expiry_probe")
                            and voter.get("may_be_paused"))
            require(state == "running" or paused_probe, f"Slot {slot} is not running")
            clock = voter.get("clock_directory")
            require(clock is not None, f"Slot {slot} has no planned clock control")
            offset = clock_offset(offset_ms)
            require(not paused_probe or offset == -30_000, "Lease expiry probe requires the suspended rewind")
            require(len(self.clock_events) < 256, "Clock action budget exhausted")
            check_prior = '[ "$old" = 0 ] || exit 1' if paused_probe else ':'
            observed = self.lab.run(f'''set -eu
cd {shlex.quote(clock)}
old=$(cat offset-ms)
{check_prior}
printf '%s\\n' "$old"
pending=$(mktemp offset.XXXXXX)
trap 'rm -f -- "$pending"' EXIT
printf '%s\n' {offset} > "$pending"
chmod 444 "$pending"
mv -f -- "$pending" offset-ms
cat offset-ms
''', timeout=15).splitlines()
            require(len(observed) == 2 and observed[1] == str(offset), f"Slot {slot} clock offset did not confirm")
            before = clock_offset(int(observed[0]))
            self.record_clock_offset(process, before, offset, time.time_ns())
            if paused_probe:
                voter["lease_probe_rewound"] = True
            return {"process": process, "offset_ms": offset}
        require(offset_ms is None, "Only a clock action can set an offset")
        if action in ("store-down", "store-up"):
            require(self.deployment.get("queue_archive") and state == "running", "No active archive fixture")
            store = self.containers["rustfs"]
            observed, current, raw = self.lab.docker("inspect", "--type", "container", "--format",
                "{{.Id}} {{.State.Status}} {{json .Config.Labels}}", store, timeout=15).split(" ", 2)
            tags = json.loads(raw)
            require(observed == store and isinstance(tags, dict) and tags.get(LABEL) == self.ident
                    and tags.get(ROLE) == "rustfs",
                    "RustFS belongs to another execution")
            down = action == "store-down"
            require(current == ("running" if down else "exited"), "Unexpected RustFS state")
            if down:
                self.lab.docker("stop", "--time", "5", store, timeout=20)
            else:
                self.lab.docker("start", store, timeout=20)
            status = self.lab.docker("inspect", "--format", "{{.State.Status}}", store, timeout=10)
            require(status == ("exited" if down else "running"), "RustFS action unconfirmed")
            return {"process": process, "store": store}
        if action == "wait-lease-expired":
            require(self.deployment.get("lease_expiry_probe") and self.lease_expiry is None
                    and voter.get("lease_probe_rewound") and not voter.get("may_be_paused")
                    and state in ("running", "exited"), "No resumed lease-expiry probe for this voter")
            return self.wait_lease_expired(slot, process)
        if action == "start":
            require(state in ("created", "exited"), f"Slot {slot} is not stopped")
            admitting = standby and not voter.get("admitted") and not self.unmanaged_standby()
            if admitting:
                require(slot == INITIAL_VOTERS and self.operator is not None, "No managed standby was reserved")
            self.lab.docker("start", process, timeout=60)
            if standby:
                # The start entrypoint execs the measured binary. Wait for its
                # native ingress before identifying the now-running daemon.
                self.wait_standby(voter, admitting)
            record = self.identity(voter, voter["plan"]["voter_sha256"])
            require(record == voter["plan"], f"Slot {slot} started with different effective limits or identity")
            if admitting:
                result = self.admit_standby(voter, record)
                voter["admitted"] = True
                return result
            if not standby:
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

    def redeploy(self, voter, selection):
        """Stop the three original voters, select a deployment, then start them.

        `docker start` keeps each container's identity, disk and limits. No
        voter starts until all have stopped, so members never run mixed
        deployments. An exit while the redeploy starts fails the action.
        """
        voters = self.voters[:INITIAL_VOTERS]
        require(voter is voters[0] and self.deployment.get("target") == "events",
                "A redeploy names slot 0 of an events deployment")
        require((selection == "queue-successor") == bool(self.deployment.get("queue_redeploy")),
                "Wrong successor for this deployment")
        containers = [other["container"] for other in voters]
        rows = self.lab.docker(
            "inspect", "--type", "container", "--format", "{{.Id}} {{.State.Status}} {{json .Config.Labels}}",
            *containers, timeout=15).splitlines()
        require(len(rows) == len(containers), "Redeploy voter inspection is incomplete")
        for slot, (expected, row) in enumerate(zip(containers, rows)):
            container, state, raw_labels = row.split(" ", 2)
            labels = json.loads(raw_labels)
            owned = {LABEL: self.ident, ROLE: "voter", SLOT: str(slot)}
            require(container == expected and state == "running" and isinstance(labels, dict)
                    and all(labels.get(key) == value for key, value in owned.items()),
                    f"Slot {slot} is not an owned running voter")
        stopped_ns = time.time_ns()
        for other in voters:
            self.lab.docker("stop", "--time", "60", other["container"], timeout=75)
            code = int(self.lab.docker("wait", other["container"], timeout=20))
            require(code == 0, f"Slot {other['slot']} exited with {code} for a redeploy")
        for other in voters:
            override = ({"queue_successor": True} if selection == "queue-successor" else {"selection": selection})
            other["configuration"] = {**other["configuration"], **override}
        self.lab.push(self.root, {
            f"slot-{other['slot']}/config.json": (json.dumps(other["configuration"], indent=2).encode(), 0o600)
            for other in voters})
        started_ns = time.time_ns()
        for other in voters:
            self.lab.docker("start", other["container"], timeout=60)
        for other in voters:
            self.wait(other, 120, ready=True, restart_exits=False)
            record = self.identity(other, other["plan"]["voter_sha256"])
            require(record == other["plan"], f"Slot {other['slot']} restarted with different limits or identity")
        return {"process": voter["container"], "redeploy": {
            "selection": selection, "stopped_ns": stopped_ns, "started_ns": started_ns, "ready_ns": time.time_ns()}}

    def wait_lease_expired(self, slot, process):
        started = self.lab.docker("inspect", "--format", "{{.State.StartedAt}}", process, timeout=15)
        require(started and not started.startswith("0001-"), "Lease-expiry subject did not start")
        code = int(self.lab.docker("wait", process, timeout=30))
        require(code > 0, f"Expired voter slot {slot} exited successfully")
        reports = []
        for line in self.lab.docker("logs", "--since", started, process, timeout=15).splitlines():
            if not line.lstrip().startswith("{"):
                continue
            try:
                report = json.loads(line)
            except ValueError:
                continue
            if isinstance(report, dict) and report.get("event") == "daemon_node_stopped":
                reports.append(report)
        expected = {"event": "daemon_node_stopped", "outcome": "fenced", "fence_code": 3,
                    "reason": "node_lease_expired"}
        require(reports == [expected], f"Slot {slot} lacks its exact joined node lease-expiry report")
        self.lease_expiry = {"slot": slot, "process": process, "exit_code": code, "report": expected}
        return {"process": process, "exit_code": code}

    def unmanaged_standby(self):
        return self.mode == "unmanaged" and (self.deployment.get("static_repair") or self.deployment.get("queue_movement"))

    def wait_standby(self, voter, admitting):
        if self.unmanaged_standby():
            self.wait(voter, 120, ready=True, restart_exits=False)
            return
        if self.deployment.get("target") == "events":
            # Catalog activation precedes public readiness. Once the new host
            # roots its boot, each original can inspect it and grant its origin.
            self.wait(voter, 120, ready=False, restart_exits=False)
            for slot in range(INITIAL_VOTERS):
                address = self.address(slot, "ingress")
                proof = self.lab.run(f"TOKEN={self.secrets['token']}\n"
                                     f'curl --noproxy \'*\' -sf -m 10 -H "authorization: Bearer $TOKEN" '
                                     f"-X POST http://{address}/fixture/standby-origin", timeout=20)
                require(json.loads(proof) == {"granted": True},
                        f"Voter {slot} refused the standby boot origin")
            if not admitting:
                return
        self.wait(voter, 120, ready=admitting, restart_exits=False)

    def admit_standby(self, voter, record):
        slot = voter["slot"]
        require(slot == INITIAL_VOTERS and self.operator is not None, "No managed standby was reserved")
        address = self.address(slot, "ingress")
        view = json.loads(self.lab.run(f"TOKEN={self.secrets['token']}\n"
                                       f'curl --noproxy \'*\' -sf -m 10 -H "authorization: Bearer $TOKEN" '
                                       f"http://{address}/observe",
                                       timeout=20))
        require(isinstance(view, dict) and view.get("standby") is True and view.get("slot") == slot
                and view.get("node") == voter["identity"]["node"]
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
        script = (f"cd {shlex.quote(self.report)} && env CELLULE_PRIMITIVE_PLAN={shlex.quote(guest)}/plan.json "
                  f"CELLULE_PRIMITIVE_REPORT={shlex.quote(self.report)} "
                  f"CELLULE_PRIMITIVE_SECRETS={shlex.quote(self.root)}/secrets RUST_BACKTRACE=1 "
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
        if self.replacement:
            results.update(self.replacement.stop())
            failures.extend(results.pop("teardown", []))
            self.voters = self.voters[:INITIAL_VOTERS]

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
            if voter.get("role") == "ordinary":
                attempt(self.lab.docker, "wait", container, timeout=10)
            if voter.get("may_be_paused"):
                state = attempt(self.lab.docker, "inspect", "--format", "{{.State.Status}}",
                                container, timeout=15)
                if state == "paused":
                    attempt(self.lab.docker, "unpause", container, timeout=30)
            if attempt(self.lab.docker, "stop", "--time", "60", container,
                                                 timeout=120) is not None:
                code = attempt(self.lab.docker, "inspect", "--format", "{{.State.ExitCode}}", container)
                results[voter["slot"]] = None if code is None else int(code)
        if "provisioner" in self.containers:
            container = self.containers["provisioner"]
            if attempt(self.lab.docker, "inspect", "--format", "{{.State.Running}}", container) == "true":
                attempt(self.lab.docker, "stop", "--time", "10", container)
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
        for network in reversed(self.networks):
            attempt(self.lab.docker, "network", "rm", network)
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
        if self.replacement:
            self.replacement.join_journals()
        if failures:
            results["teardown"] = failures
        return results


def check_node_image(lab, image, isolated, manifest):
    inventory = json.loads(lab.docker(*isolated, "cat", image, "/usr/local/bin/node-inventory.json"))
    executable = f"{NODE_PREFIX}/bin/node"
    require(isinstance(inventory, dict) and inventory.get("prefix") == NODE_PREFIX
            and inventory.get("executable") == executable and inventory.get("entry") == f"{NODE_APP}/app.mjs"
            and inventory.get("working_directory") == NODE_APP, "Unexpected fixed Node runtime paths")
    files = inventory.get("files")
    require(isinstance(files, dict) and set(files) == {executable, *(f"{NODE_APP}/{name}" for name in NODE_STORAGE_FILES)}
            and all(isinstance(file, dict) for file in files.values()), "Unexpected Node inventory files")
    for name, source in NODE_STORAGE_FILES.items():
        member = files[f"{NODE_APP}/{name}"]
        require(member.get("executable") is False and member.get("sha256") == manifest.get(source)
                and source in manifest, f"Node inventory differs from committed source at {source}")
    executable_digest = lab.docker(*isolated, "sha256sum", image, executable).split()[0]
    require(files[executable].get("executable") is True and files[executable].get("sha256") == executable_digest,
            "The image Node executable differs from its inventory")


def require_lab_capacity(lab, voter_slots):
    os_type, cgroups, cpus, memory = lab.docker(
        "info", "--format", "{{.OSType}} {{.CgroupVersion}} {{.NCPU}} {{.MemTotal}}").split()
    require(os_type == "linux" and cgroups == "2", "The lab needs Linux with cgroup v2")
    required_cpus = voter_slots + 2
    required_gib = 3 * voter_slots + 2.5
    require(int(cpus) >= required_cpus and int(memory) >= voter_slots * MEMORY_BYTES + 2 * GIB + GIB // 2,
            f"The lab needs {required_cpus} CPUs and {required_gib:g} GiB for {voter_slots} voters, RustFS, the test and the CLI")


def image_binaries(feature, runtime, *, guest_storage_retry=False, voter_only=False, ordinary=False):
    if ordinary:
        require(feature == "native" and not voter_only and not guest_storage_retry, "Invalid ordinary voter")
        return "/usr/local/bin", {**BINARIES, "voter": "native_node"}
    if voter_only:
        require(feature == "native" and not guest_storage_retry,
                "The voter-only image is for native diagnostics")
        return "/usr/local/bin", {"voter": BINARIES["voter"]}
    if feature == "native":
        return "/usr/local/bin", BINARIES
    require(GUEST_FEATURES.get(runtime) == feature, "The runtime does not match the voter feature")
    binaries = GUEST_BINARIES[runtime]
    if guest_storage_retry:
        binaries = {**binaries, "test": BINARIES["test"]}
    return (PYTHON_BIN if runtime == "CPython" else "/usr/local/bin"), binaries


def preflight(lab, image, revision, manifest, *, voter_slots=3, feature="native", runtime="Node",
              guest_storage_retry=False, voter_only=False, sql_child_reply=False, event_append_reply=False, ordinary=False):
    """Check the lab and the image before any resource exists.

    The lab is Linux with cgroup v2 and room for the live voters, RustFS, the test
    and the CLI. No other execution's container is live. The image was built
    from this committed source, and its manifest and guest build mode match.
    Returns each role's executable digest inside the image.
    """
    binary_root, binaries = image_binaries(feature, runtime, guest_storage_retry=guest_storage_retry,
                                           voter_only=voter_only, ordinary=ordinary)
    require(not sql_child_reply or (feature != "native" and guest_storage_retry),
            "The SQL child reply probe requires compiled guest binaries")
    require(not event_append_reply or (feature == "native" and not voter_only),
            "The event append reply probe requires the native voter image")
    require_lab_capacity(lab, voter_slots)
    require(not lab.docker("ps", "-q", "--filter", f"label={LABEL}"), "Another execution's container is live")
    require(re.fullmatch(r"sha256:[0-9a-f]{64}", image) is not None, "Name the image by its immutable ID")
    require(lab.docker("image", "inspect", "--format",
                       '{{index .Config.Labels "org.opencontainers.image.revision"}}', image) == revision,
            "The image was built from another source revision")
    if not voter_only:
        qualification = lab.docker("image", "inspect", "--format",
                                   '{{index .Config.Labels "' + SQL_REPLY_LOSS_LABEL + '"}}', image)
        require(qualification == ("1" if sql_child_reply or event_append_reply else "0"),
                "The image's SQL reply-loss build mode differs from this run")
    isolated = ("run", "--rm", "--network", "none", "--entrypoint")
    embedded = {}
    for line in lab.docker(*isolated, "cat", image, f"{binary_root}/{MANIFEST}").splitlines():
        digest, path = line.split("  ", 1)
        embedded[path] = digest
    require(embedded == manifest, "The image's embedded source manifest differs from this checkout")
    digests = {role: lab.docker(*isolated, "sha256sum", image, f"{binary_root}/{name}").split()[0]
               for role, name in binaries.items()}
    require(all(re.fullmatch(r"[0-9a-f]{64}", digest) for digest in digests.values()),
            "Invalid executable digest inside the image")
    if feature != "native":
        if not guest_storage_retry:
            require(digests["test"] == manifest.get(GUEST_DRIVER),
                    f"The {runtime} diagnostic driver differs from committed source")
        if runtime == "Node":
            check_node_image(lab, image, isolated, manifest)
    return digests


def allocate_guest_run(lab):
    """Keep retained disks private to this invocation, including report resumes."""
    home = Path(lab.run('printf %s "$HOME"'))
    require(home.is_absolute(), "The Docker lab needs an absolute guest home")
    parent = home / "cellule-primitive"
    directory = Path(lab.run("set -eu\numask 077\n"
                             f"mkdir -p -- {shlex.quote(str(parent))}\n"
                             f"mktemp -d -- {shlex.quote(str(parent / 'run.XXXXXXXXXX'))}").rstrip("\n"))
    require(directory.parent == parent and re.fullmatch(r"run\.[A-Za-z0-9]{10}", directory.name),
            "The Docker lab returned an invalid run directory")
    return str(directory)


def read_v8_package(lab, image):
    return read_image_package(lab, image, V8_PACKAGE, V8_STORAGE_FILES, MAX_PACKAGE_BYTES)


def read_python_package(lab, image):
    return read_image_package(lab, image, f"{PYTHON_BIN}/python-package", PYTHON_STORAGE_FILES,
                              MAX_PYTHON_PACKAGE_BYTES)


def read_image_package(lab, image, package, members, limit):
    """Copy the build output from the preflighted immutable image without starting it."""
    with tempfile.TemporaryDirectory() as directory:
        helper = lab.docker("create", "--network", "none", "--label", f"{LABEL}=staging", image)
        try:
            files = {}
            for name in sorted(members):
                target = Path(directory) / name
                lab.docker("cp", f"{helper}:{package}/{name}", str(target))
                require(not target.is_symlink() and target.is_file() and 0 < target.stat().st_size <= limit,
                        f"Expected a bounded regular build artifact at {name}")
                files[name] = target.read_bytes()
            return files
        finally:
            lab.docker("rm", helper)


def stage_image(lab, image, report, guest_report, digests, *, feature="native", application=None, runtime="Node",
                guest_storage_retry=False, voter_only=False, binary_dir=None, ordinary=False):
    """Copy the image's executables under the host report and the guest mirror, checking each digest."""
    binary_root, binaries = image_binaries(feature, runtime, guest_storage_retry=guest_storage_retry,
                                           voter_only=voter_only, ordinary=ordinary)
    require(set(digests) == set(binaries), "The staged executable roles differ from preflight")
    if feature != "native":
        require(isinstance(application, str) and re.fullmatch(r"[0-9a-f]{64}", application)
                and application not in digests.values(), f"{runtime} application must be a distinct verified artifact")
    binary_dir = binary_dir or Path("binaries") / feature
    directory = report / binary_dir
    directory.mkdir(parents=True, exist_ok=True)
    helper = lab.docker("create", "--network", "none", "--label", f"{LABEL}=staging", image)
    try:
        for role, name in binaries.items():
            target = directory / role
            if not target.exists():
                lab.docker("cp", f"{helper}:{binary_root}/{name}", str(target))
                target.chmod(0o755)
            with open(target, "rb") as stream:
                require(hashlib.file_digest(stream, "sha256").hexdigest() == digests[role],
                        f"The report binds a different {role} executable; use a new report")
        quoted = shlex.quote(f"{guest_report}/{binary_dir}")
        lab.run(f"mkdir -p -m 700 {quoted} && " + " && ".join(
            f"docker cp {helper}:{binary_root}/{name} {quoted}/{role}"
            for role, name in binaries.items()))
        listed = dict(reversed(line.split("  ", 1)) for line in lab.run(
            f"cd {quoted} && sha256sum {' '.join(binaries)}").splitlines())
        require(all(listed.get(role) == digests[role] for role in binaries), "The guest mirror's executables differ")
    finally:
        lab.docker("rm", helper)
    return {**digests, "application": digests["voter"] if feature == "native" else application}
