#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Platforms for the CG-17 primitive runner: where one execution's voters run.

Both platforms deploy the same way. They start RustFS, write each slot's
configuration, provision the namespaces with the voter's `provision` mode and
start the voters one at a time. In managed namespaces the compiled CLI then
admits each node's capacity and creates the first groups through the operator
API that slot 0 serves. A voter that exits before it serves gets a retained
restart, on the same disk and, on Docker, in the same container.

`primitive_docker.Docker` runs each voter in its own constrained container on
a Colima lab and records the execution's Docker events; its runs can be
evidence. `Development` runs native processes on loopback, which nothing
constrains; its runs are never evidence.
"""

import hashlib
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import subprocess
import time
import urllib.error
import urllib.request

import store_probe

ROOT = Path(__file__).resolve().parents[2]
TLS = ROOT / "crates/cellar/transport/tcp/fixtures"
GIB = 1024 ** 3
# Requested voter limits. Docker enforces them; the development platform does not.
CPU_MILLIS = 1000
MEMORY_BYTES = 3 * GIB
# The operator API's fleet, and each namespace's first group as
# examples/primitive-coverage fixes them: namespace, group, incarnation.
FLEET = "primitive"
FIRST_GROUPS = (("02" * 16, "05" * 16, "04" * 16), ("03" * 16, "06" * 16, "07" * 16))
# A voter that exits before it serves is restarted on its retained disk at
# most this many times. Its startup may refuse on an unconfirmed fleet write.
RESTARTS = 2


class RunnerError(RuntimeError):
    pass


def require(condition, message):
    if not condition:
        raise RunnerError(message)


def hex16(byte):
    return f"{byte:02x}" * 16


def redact(text, values):
    for value in sorted((value for value in values if value), key=len, reverse=True):
        text = text.replace(value, "[redacted]")
    return text


def free_ports(count):
    sockets = []
    try:
        for _ in range(count):
            listener = socket.socket()
            listener.bind(("127.0.0.1", 0))
            sockets.append(listener)
        return [listener.getsockname()[1] for listener in sockets]
    finally:
        for listener in sockets:
            listener.close()


def request(url, token, body=None, timeout=5):
    """One authenticated call: GET, or POST with a JSON body. Returns (status, JSON)."""
    data = None if body is None else json.dumps(body).encode()
    query = urllib.request.Request(url, data=data, method="GET" if body is None else "POST",
                                   headers={"authorization": f"Bearer {token}", "content-type": "application/json"})
    try:
        with urllib.request.urlopen(query, timeout=timeout) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as error:
        with error:
            return error.code, None
    except (OSError, ValueError):
        return None, None


def evidence(record):
    """The digest a capacity attestation cites: the slot's process record."""
    return hashlib.sha256(json.dumps(record, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def development_process(execution, slot, pid, started_ns, disk, voter_sha256):
    """The observation record of one unconstrained native voter.

    Nothing enforces limits on this platform: the cgroup names the process and
    the limits are the requested ones, never measured.
    """
    ident = hashlib.sha256(f"development\0{execution}\0{slot}\0{pid}\0{started_ns}".encode()).hexdigest()
    return {"id": ident, "disk": str(disk), "cgroup": f"unconstrained:{pid}", "cpu_millis": CPU_MILLIS,
            "memory_bytes": MEMORY_BYTES, "voter_sha256": voter_sha256}


def slot_configuration(slot, mode, deployment, paths, store, ingress, admin, voters):
    """One voter's examples/primitive-coverage configuration."""
    config = {"format": 1, "slot": slot, "mode": mode, "image": deployment["image"],
              "minimum": deployment["minimum"], "token": paths["token"], "version_key": paths["version_key"],
              "tls": {"ca": paths["ca"], "certificate": paths["certificate"], "key": paths["key"]},
              "store": store, "ingress": ingress, "voters": voters}
    if deployment.get("binding") == "kv":
        config["binding"] = "kv"
    if admin is not None:
        config["admin"] = admin
    return config


class Operator:
    """The compiled CLI against slot 0's fleet operator API.

    Every mutation carries its request identity and expected revision. A
    failed call is replayed exactly: an unknown outcome then returns the
    original admission if it committed, as the CLI's contract requires.
    """

    def __init__(self, execute, put, admin, token):
        self.execute, self.put, self.admin, self.token = execute, put, admin, token
        self.catalog = None

    def call(self, *args, attempts=8):
        argv = ["raft", "fleet", *args, "--fleet", FLEET, "--admin-url", self.admin, "--json"]
        if self.catalog is not None:
            argv += ["--catalog-id", self.catalog]
        failure = ""
        for attempt in range(attempts):
            code, output, errors = self.execute(argv, {"CELLAR_ADMIN_TOKEN": self.token})
            if code == 0:
                return json.loads(output)
            failure = (errors or output).strip()[-600:]
            time.sleep(min(0.5 * 2 ** attempt, 5))
        raise RunnerError(f"cellar raft fleet {' '.join(args[:2])} failed: {failure}")

    def provision(self, nodes, capacity):
        """Admit each node's capacity, then create both namespaces' first groups.

        `capacity(index, revision)` returns the path of that node's attestation.
        """
        status = self.call("status")
        self.catalog = status["catalog_id"]
        for index, node in enumerate(nodes):
            attestation = capacity(index, status["observed_revision"])
            for offset, verb in enumerate(("qualify", "activate")):
                revision = self.call("status")["observed_revision"]
                self.call("nodes", verb, node, "--attestation", attestation, "--operation-id",
                          hex16(30 + 2 * index + offset), "--expected-revision", str(revision))
        voters = [{"node_id": node, "member_id": index + 1} for index, node in enumerate(nodes)]
        for tag, (namespace, group, incarnation) in zip((40, 50), FIRST_GROUPS):
            standby = self.call("first-group", "standby", namespace)["standby"]
            revision = self.call("status")["observed_revision"]
            reservation = {"catalog_id": self.catalog, "namespace_id": namespace, "standby": standby,
                           "request_id": hex16(tag), "operation_id": hex16(tag + 1), "expected_revision": revision,
                           "publication_id": hex16(tag + 2), "group_id": group, "incarnation_id": incarnation,
                           "creation_id": hex16(tag + 3), "voters": voters}
            setup = {"reservation": reservation,
                     "publication": {"request_id": hex16(tag + 4), "expected_revision": revision + 1},
                     "archive": {"request_id": hex16(tag + 5), "expected_revision": revision + 2}}
            applied = self.call("first-group", "apply", namespace, "--plan",
                                self.put(f"first-group-{tag}.json", json.dumps(setup).encode()))
            require(applied["archive"]["stage"] == "archive_initialized",
                    f"first group of namespace {namespace} was not archived")


class Development:
    """Native voters and a native RustFS server on loopback for one execution.

    Faults signal processes, restart them on the same directory and stop
    RustFS. Development only: never primitive evidence.
    """

    name = "development"

    def __init__(self, private, binaries, rustfs, mode, deployment, log="warn"):
        self.private, self.binaries, self.rustfs, self.log = Path(private), binaries, rustfs, log
        self.mode, self.deployment = mode, deployment
        self.private.mkdir(parents=True)
        self.voters, self.store, self.restarts = [], None, {}
        self.secrets = {"token": secrets.token_hex(32), "access": secrets.token_hex(10),
                        "secret": secrets.token_hex(32), "version_key": secrets.token_hex(32)}

    def secret_values(self):
        return list(self.secrets.values())

    def start_rustfs(self):
        port, = free_ports(1)
        data = self.private / "rustfs"
        data.mkdir()
        environment = {"PATH": os.environ.get("PATH", ""), "RUSTFS_ACCESS_KEY": self.secrets["access"],
                       "RUSTFS_SECRET_KEY": self.secrets["secret"], "RUSTFS_CONSOLE_ENABLE": "false",
                       "RUSTFS_OBS_LOGGER_LEVEL": "error"}
        log = open(self.private / "rustfs.log", "wb")
        self.store = subprocess.Popen([self.rustfs, "server", "--address", f"127.0.0.1:{port}", str(data)],
                                      env=environment, stdout=log, stderr=subprocess.STDOUT)
        log.close()
        self.endpoint = f"http://127.0.0.1:{port}"
        self.bucket = probe_bucket(self.endpoint, self.secrets)
        return {"endpoint": self.endpoint, "bucket": self.bucket, "prefix": "run"}

    def environment(self, config):
        return {"PATH": os.environ.get("PATH", ""), "CELLAR_PRIMITIVE_COVERAGE": str(config),
                "AWS_ACCESS_KEY_ID": self.secrets["access"], "AWS_SECRET_ACCESS_KEY": self.secrets["secret"],
                "AWS_REGION": "us-east-1", "AWS_EC2_METADATA_DISABLED": "true", "RUST_LOG": self.log,
                "CELLAR_TOKIO_THREADS": "2", "CELLAR_SHUTDOWN_TOTAL_MS": "10000",
                "CELLAR_SHUTDOWN_REPORT_JSON": "1"}

    def configure(self, slots, store):
        """Allocate every slot's endpoints and write each voter's configuration."""
        for name, value in (("token", self.secrets["token"]), ("version-key", self.secrets["version_key"])):
            (self.private / name).write_text(value + "\n")
            (self.private / name).chmod(0o600)
        paths = {"token": str(self.private / "token"), "version_key": str(self.private / "version-key"),
                 "ca": str(TLS / "ca.der"), "certificate": str(TLS / "server.der"), "key": str(TLS / "key.der")}
        voters = []
        for slot in range(slots):
            public, internal, ingress, control, data, query, admin = free_ports(7)
            voters.append({
                "slot": slot, "disk": self.private / f"slot-{slot}", "public": public, "internal": internal,
                "ingress": ingress, "admin": admin, "identity": {
                    "node": secrets.token_hex(16), "disk": secrets.token_hex(16), "process": secrets.token_hex(16),
                    "label": f"primitive-{slot}", "control": f"127.0.0.1:{control}",
                    "data": f"127.0.0.1:{data}", "query": f"127.0.0.1:{query}"}})
        for voter in voters:
            voter["disk"].mkdir()
            voter["config"] = self.private / f"slot-{voter['slot']}.json"
            admin = ({"listen": f"127.0.0.1:{voter['admin']}", "state": str(voter["disk"] / "operator")}
                     if self.mode == "managed" and voter["slot"] == 0 else None)
            write_json(voter["config"], slot_configuration(
                voter["slot"], self.mode, self.deployment, paths, store, f"127.0.0.1:{voter['ingress']}", admin,
                [other["identity"] for other in voters]))
        self.voters = voters

    def provision(self):
        directory = self.private / "provision"
        log = self.private / "provision.log"
        with open(log, "wb") as output:
            code = subprocess.run([self.binaries["voter"], "provision", str(directory)],
                                  env=self.environment(self.voters[0]["config"]), stdout=output,
                                  stderr=subprocess.STDOUT, timeout=300).returncode
        require(code == 0, f"provisioning failed ({code}); see {log}")

    def start(self, voter):
        arguments = [self.binaries["voter"], "--data-dir", str(voter["disk"]), "--listen",
                     f"127.0.0.1:{voter['public']}", "--internal-listen", f"127.0.0.1:{voter['internal']}",
                     "--bucket", f"s3://{self.bucket}/run/node", "--endpoint", self.endpoint, "--region", "us-east-1"]
        environment = {**self.environment(voter["config"]), "CELLAR_NODE": voter["identity"]["label"]}
        log = open(self.private / f"slot-{voter['slot']}.log", "ab")
        voter["process"] = subprocess.Popen(arguments, env=environment, stdout=log, stderr=subprocess.STDOUT)
        log.close()
        voter["started_ns"] = time.time_ns()

    def wait(self, voter, deadline, ready):
        """Wait until the voter's ingress answers, or answers 200 when `ready`.

        A voter that exits first gets a retained restart on the same disk.
        """
        while True:
            code = voter["process"].poll()
            if code is not None:
                restarts = self.restarts.get(voter["slot"], 0)
                require(restarts < RESTARTS, f"voter slot {voter['slot']} exited with {code}")
                self.restarts[voter["slot"]] = restarts + 1
                self.start(voter)
                continue
            status, _ = request(f"http://127.0.0.1:{voter['ingress']}/observe", self.secrets["token"])
            if status == 200 or status is not None and not ready:
                return
            require(time.monotonic() < deadline, f"voter slot {voter['slot']} did not open its ingress")
            time.sleep(0.25)

    def execute(self, argv, environment):
        completed = subprocess.run([self.binaries["cli"], *argv], capture_output=True, text=True, timeout=120,
                                   env={"PATH": os.environ.get("PATH", ""), **environment})
        return completed.returncode, completed.stdout, completed.stderr

    def put(self, name, data):
        path = self.private / "operator" / name
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(data)
        return str(path)

    def capacity(self, index, revision):
        """The declared limits; nothing on this platform enforces them."""
        voter = self.voters[index]
        record = {"cgroup": f"unconstrained:{voter['process'].pid}", "cpu_millis": CPU_MILLIS,
                  "memory_bytes": MEMORY_BYTES}
        status, attestation = request(f"http://127.0.0.1:{voter['ingress']}/capacity", self.secrets["token"], {
            "revision": revision, "cpu_millis": CPU_MILLIS, "memory_bytes": MEMORY_BYTES,
            "memory_swap_disabled": True, "used_memory_bytes": 64 * 1024 * 1024, "used_durable_bytes": 1024 * 1024,
            "evidence_sha256": evidence(record), "evidence_reference": f"development:{record['cgroup']}"},
            timeout=60)
        require(status == 200, f"voter slot {index} returned no capacity attestation ({status})")
        return self.put(f"capacity-{index}.json", json.dumps(attestation).encode())

    def deploy(self, slots, voter_sha256, execution, timeout=600):
        store = self.start_rustfs()
        self.configure(slots, store)
        self.provision()
        deadline = time.monotonic() + timeout
        # A managed voter roots its cold boot in the fleet catalog with a
        # compare-and-swap, so voters start one at a time: each opens its
        # ingress only after its boot is rooted.
        for voter in self.voters:
            self.start(voter)
            self.wait(voter, deadline, ready=False)
        if self.mode == "managed":
            Operator(self.execute, self.put, f"http://127.0.0.1:{self.voters[0]['admin']}",
                     self.secrets["token"]).provision([voter["identity"]["node"] for voter in self.voters],
                                                      self.capacity)
        for voter in self.voters:
            self.wait(voter, deadline, ready=True)
        processes = [development_process(execution, voter["slot"], voter["process"].pid, voter["started_ns"],
                                          voter["disk"], voter_sha256) for voter in self.voters]
        records = [{"slot": voter["slot"], "role": "voter", "process": process["id"], "endpoints": {
            "public": f"http://127.0.0.1:{voter['public']}",
            "command": f"http://127.0.0.1:{voter['ingress']}",
            "observation": f"http://127.0.0.1:{voter['ingress']}/observe",
            "peer": f"127.0.0.1:{voter['internal']}"}} for voter, process in zip(self.voters, processes)]
        if self.mode == "managed":
            records[0]["endpoints"]["admin"] = f"http://127.0.0.1:{self.voters[0]['admin']}"
        return processes, records, {"container": None, **store}

    def run_test(self, report, ident, argv, timeout):
        """Run the exact case from the report root. Returns (stdout, stderr, exit code)."""
        secret = self.private / "secrets"
        secret.mkdir()
        (secret / "token").write_text(self.secrets["token"] + "\n")
        (secret / "token").chmod(0o600)
        environment = {"PATH": os.environ.get("PATH", ""), "RUST_BACKTRACE": "1",
                       "CELLAR_PRIMITIVE_PLAN": str(report / "executions" / ident / "plan.json"),
                       "CELLAR_PRIMITIVE_REPORT": str(report), "CELLAR_PRIMITIVE_SECRETS": str(secret)}
        try:
            completed = subprocess.run(argv, cwd=report, env=environment, capture_output=True, timeout=timeout)
            return completed.stdout, completed.stderr, completed.returncode
        except subprocess.TimeoutExpired as error:
            return error.stdout or b"", (error.stderr or b"") + b"\ntest deadline expired\n", None

    def stop(self):
        """Stop every voter with SIGTERM and join it, then stop RustFS."""
        results = {}
        for voter in self.voters:
            process = voter.get("process")
            if process is None or process.poll() is not None:
                results[voter["slot"]] = None if process is None else process.returncode
                continue
            process.send_signal(signal.SIGTERM)
            try:
                results[voter["slot"]] = process.wait(60)
            except subprocess.TimeoutExpired:
                process.kill()
                results[voter["slot"]] = process.wait(10)
        if self.store is not None and self.store.poll() is None:
            self.store.terminate()
            try:
                self.store.wait(30)
            except subprocess.TimeoutExpired:
                self.store.kill()
                self.store.wait(10)
        return results


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def probe_bucket(endpoint, keys):
    """Create the execution's bucket once the store accepts conditional writes.

    A server that reports ready can still refuse its first writes.
    """
    store_probe.wait_store_ready(endpoint)
    for attempt in range(30):
        bucket = "primitive-" + secrets.token_hex(6)
        try:
            store_probe.probe(endpoint, bucket, keys["access"], keys["secret"])
            return bucket
        except RuntimeError:
            require(attempt < 29, "RustFS refused the bucket probe")
            time.sleep(1)
    raise RunnerError("RustFS refused the bucket probe")
