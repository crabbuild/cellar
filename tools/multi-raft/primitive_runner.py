#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""CG-17 primitive runner: plan executions, run them on a platform, check every cell.

An execution runs one exact case once, on one fresh deployment, and covers every
cell of its plan. The runner owns the physical facts. It starts the voter
processes, hashes the executables and writes the plan and one context per cell
before the test starts. It then runs the exact case from the report root and
checks each cell with `primitive_coverage.check_run`.

The development platform runs the same drivers against unconstrained native
voters and a native RustFS server on loopback. It checks flow and artifact shape
only. Its plans, contexts and observations say `development`, which acceptance
refuses, so a development run is never primitive evidence.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request

import primitive_coverage as coverage
import store_probe

ROOT = coverage.ROOT
TEST = "native_cell_groups_primitives"
# Process slots and initial voters per scenario. Every slot exists, with its
# process identity, before the test starts.
SLOTS = {"retry": (3, 3), "leader": (4, 3), "movement": (4, 3), "archive": (4, 3),
         "disaster": (6, 3), "shutdown": (3, 3)}
# The deployment axes every cell of an execution shares, plus the batched
# entry, minimum and occupancy of the default batching.
SHARED = ("backend", "feature", "image", "namespace", "minimum", "occupancy", "provider")
ROLES = ("application", "cli", "test", "voter")
GIB = 1024 ** 3
# Requested voter limits. The development platform enforces neither.
CPU_MILLIS = 1000
MEMORY_BYTES = 3 * GIB
TLS = ROOT / "crates/cellar/transport/tcp/fixtures"


class RunnerError(RuntimeError):
    pass


def require(condition, message):
    if not condition:
        raise RunnerError(message)


def sha_file(path):
    with open(path, "rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def load_inventory(repository=ROOT):
    package = repository / coverage.PACKAGE
    contracts = {name: (package / name).read_bytes() for name in coverage.CONTRACTS}
    tasks = coverage.read_json((package / "tasks.json").read_bytes())["tasks"]
    task = next(task for task in tasks if task["id"] == "CG-17")
    return coverage.load_contracts(contracts, {case["name"] for case in task["test_cases"]})


def execution_name(entry, scenario, config):
    """A stable, readable name for one planned execution."""
    if config["backend"] == "cell-group-raft" and scenario != "compatibility":
        code = f'{config["namespace"][0]}{config["image"][0]}{config["minimum"][0]}{config["occupancy"]}'
    else:
        code = hashlib.sha256(json.dumps(config, sort_keys=True).encode()).hexdigest()[:8]
    return f"{entry}-{scenario}-{code}"


def plan(inventory, entries=None, scenarios=None, namespaces=None):
    """Batch the reviewed cells into executions with the default batching.

    The cells of one execution share their case, scenario, deployment axes,
    entry, minimum and occupancy; they differ only in public path. Managed
    namespaces come first.
    """
    executions = {}
    for cell, (entry, scenario, case, config, faults) in coverage.cells(inventory):
        if (entries and entry["id"] not in entries or scenarios and scenario not in scenarios
                or namespaces and config["namespace"] not in namespaces):
            continue
        key = (case, scenario, entry["id"], *(config[axis] for axis in SHARED))
        execution = executions.setdefault(key, {
            "name": execution_name(entry["id"], scenario, config), "case": case, "entry": entry["id"],
            "scenario": scenario, "deployment": {axis: config[axis] for axis in SHARED}, "cells": []})
        execution["cells"].append({"cell": cell, "configuration": config, "faults": sorted(faults)})
    ordered = sorted(executions.values(), key=lambda execution: (
        execution["deployment"]["namespace"] != "managed", execution["deployment"]["namespace"],
        execution["entry"], execution["scenario"],
        *(str(execution["deployment"][axis]) for axis in SHARED)))
    require(len({execution["name"] for execution in ordered}) == len(ordered), "Duplicate execution name")
    return ordered


def execution_id(report, name, private=None):
    """A new identity per attempt; a rerun never reuses a failed attempt's directories."""
    attempt = 1
    while (report / "executions" / f"{name}-{attempt}").exists() or (
            private is not None and (private / f"{name}-{attempt}").exists()):
        attempt += 1
    ident = f"{name}-{attempt}"
    require(coverage.matches(ident, coverage.ID) and len(ident) <= 64, f"Invalid execution identity {ident}")
    return ident


def stage_binaries(report, voter, cli, test):
    """Copy the executables under the report and hash each role.

    In native feature modes the application compiles into its own daemon, so
    the application and voter roles name one executable.
    """
    directory = report / "binaries" / "native"
    directory.mkdir(parents=True, exist_ok=True)
    digests = {}
    for role, source in (("voter", voter), ("cli", cli), ("test", test)):
        target = directory / role
        if target.exists():
            require(sha_file(target) == sha_file(source),
                    f"The report already binds a different {role} executable; use a new report")
        else:
            shutil.copy2(source, target)
            target.chmod(0o755)
        digests[role] = sha_file(target)
    digests["application"] = digests["voter"]
    return {role: digests[role] for role in sorted(ROLES)}


def write_plan(report, ident, planned, platform, revision, binaries, processes, slots, rustfs):
    """Write the format-1 plan and one context per cell, with empty artifact directories."""
    require(platform in coverage.PLATFORMS, "Unknown platform")
    require(coverage.matches(revision, coverage.REVISION), "Invalid source revision")
    require(sorted(binaries) == sorted(ROLES) and all(coverage.matches(d, coverage.SHA) for d in binaries.values()),
            "Every executable role needs a digest")
    require(all(process["voter_sha256"] == binaries["voter"] for process in processes),
            "A process runs an unlisted voter executable")
    directory = report / "executions" / ident
    directory.mkdir(parents=True)
    contexts = []
    for index, cell in enumerate(planned["cells"]):
        prefix = f"executions/{ident}/cells/{index}"
        (report / prefix / "artifacts").mkdir(parents=True)
        context = {
            "format": 1, "platform": platform, "cell": cell["cell"], "entry": planned["entry"],
            "scenario": planned["scenario"], "case": planned["case"], "source_revision": revision,
            "configuration": cell["configuration"], "faults": cell["faults"], "binaries": binaries,
            "processes": processes, "artifact_prefix": f"{prefix}/artifacts",
        }
        write_json(report / prefix / "context.json", context)
        contexts.append(f"{prefix}/context.json")
    write_json(directory / "plan.json", {
        "format": 1, "execution": ident, "platform": platform, "case": planned["case"],
        "source_revision": revision, "binaries": binaries, "processes": processes, "slots": slots,
        "rustfs": rustfs, "cells": contexts,
    })
    return directory / "plan.json", contexts


def development_process(execution, slot, pid, started_ns, disk, voter_sha256):
    """The observation record of one unconstrained native voter.

    Nothing enforces limits on this platform: the cgroup names the process and
    the limits are the requested ones, never measured.
    """
    ident = hashlib.sha256(f"development\0{execution}\0{slot}\0{pid}\0{started_ns}".encode()).hexdigest()
    return {"id": ident, "disk": str(disk), "cgroup": f"unconstrained:{pid}", "cpu_millis": CPU_MILLIS,
            "memory_bytes": MEMORY_BYTES, "voter_sha256": voter_sha256}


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


def request(url, token, method="GET", timeout=5):
    query = urllib.request.Request(url, method=method, headers={"authorization": f"Bearer {token}"})
    try:
        with urllib.request.urlopen(query, timeout=timeout) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as error:
        with error:
            return error.code, None
    except (OSError, ValueError):
        return None, None


class Development:
    """Native voters and a native RustFS server on loopback for one execution.

    Faults signal processes, restart them on the same directory and stop
    RustFS. Development only: never primitive evidence.
    """

    name = "development"

    def __init__(self, private, voter, rustfs, mode, deployment, log="warn"):
        self.private, self.voter, self.rustfs, self.log = Path(private), Path(voter), rustfs, log
        self.mode, self.deployment = mode, deployment
        self.private.mkdir(parents=True)
        self.voters, self.store = [], None
        self.secrets = {"token": secrets.token_hex(32), "access": secrets.token_hex(10),
                        "secret": secrets.token_hex(32), "version_key": secrets.token_hex(32)}

    def secret_values(self):
        return list(self.secrets.values())

    def write_secrets(self, directory):
        """The test's private directory: only the application bearer token."""
        directory.mkdir(parents=True)
        (directory / "token").write_text(self.secrets["token"] + "\n")
        (directory / "token").chmod(0o600)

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
        store_probe.wait_store_ready(self.endpoint)
        # Creates the bucket and checks the conditional operations Raft relies
        # on. A server that reports ready can still refuse its first writes.
        for attempt in range(30):
            self.bucket = "primitive-" + secrets.token_hex(6)
            try:
                store_probe.probe(self.endpoint, self.bucket, self.secrets["access"], self.secrets["secret"])
                break
            except RuntimeError:
                require(attempt < 29, "RustFS refused the bucket probe")
                time.sleep(1)
        return {"endpoint": self.endpoint, "bucket": self.bucket, "prefix": "run"}

    def environment(self, config):
        return {"PATH": os.environ.get("PATH", ""), "CELLAR_PRIMITIVE_COVERAGE": str(config),
                "AWS_ACCESS_KEY_ID": self.secrets["access"], "AWS_SECRET_ACCESS_KEY": self.secrets["secret"],
                "AWS_REGION": "us-east-1", "AWS_EC2_METADATA_DISABLED": "true", "RUST_LOG": self.log,
                "CELLAR_TOKIO_THREADS": "2", "CELLAR_SHUTDOWN_TOTAL_MS": "10000",
                "CELLAR_SHUTDOWN_REPORT_JSON": "1"}

    def configure(self, slots):
        """Allocate every slot's endpoints and write each voter's configuration."""
        (self.private / "token").write_text(self.secrets["token"] + "\n")
        (self.private / "version-key").write_text(self.secrets["version_key"] + "\n")
        for path in ("token", "version-key"):
            (self.private / path).chmod(0o600)
        voters = []
        for slot in range(slots):
            public, internal, ingress, control, data, query = free_ports(6)
            voters.append({
                "slot": slot, "disk": self.private / f"slot-{slot}", "public": public, "internal": internal,
                "ingress": ingress, "identity": {
                    "node": secrets.token_hex(16), "disk": secrets.token_hex(16), "process": secrets.token_hex(16),
                    "label": f"primitive-{slot}", "control": f"127.0.0.1:{control}",
                    "data": f"127.0.0.1:{data}", "query": f"127.0.0.1:{query}"}})
        for voter in voters:
            voter["disk"].mkdir()
            voter["config"] = self.private / f"slot-{voter['slot']}.json"
            write_json(voter["config"], {
                "format": 1, "slot": voter["slot"], "mode": self.mode, "image": self.deployment["image"],
                "minimum": self.deployment["minimum"], "token": str(self.private / "token"),
                "version_key": str(self.private / "version-key"),
                "tls": {"ca": str(TLS / "ca.der"), "certificate": str(TLS / "server.der"),
                        "key": str(TLS / "key.der")},
                "store": self.store_config, "ingress": f"127.0.0.1:{voter['ingress']}",
                "voters": [other["identity"] for other in voters]})
        self.voters = voters
        return voters

    def provision(self):
        directory = self.private / "provision"
        log = self.private / "provision.log"
        with open(log, "wb") as output:
            code = subprocess.run([self.voter, "provision", str(directory)],
                                  env=self.environment(self.voters[0]["config"]), stdout=output,
                                  stderr=subprocess.STDOUT, timeout=300).returncode
        require(code == 0, f"provisioning failed ({code}); see {log}")

    def start(self, voter):
        arguments = [self.voter, "--data-dir", str(voter["disk"]), "--listen", f"127.0.0.1:{voter['public']}",
                     "--internal-listen", f"127.0.0.1:{voter['internal']}", "--bucket",
                     f"s3://{self.bucket}/run/node", "--endpoint", self.endpoint, "--region", "us-east-1"]
        environment = {**self.environment(voter["config"]), "CELLAR_NODE": voter["identity"]["label"]}
        log = open(self.private / f"slot-{voter['slot']}.log", "ab")
        voter["process"] = subprocess.Popen(arguments, env=environment, stdout=log, stderr=subprocess.STDOUT)
        log.close()
        voter["started_ns"] = time.time_ns()

    def wait(self, voter, deadline, ready):
        """Wait until the voter's ingress answers, or answers 200 when `ready`."""
        while True:
            code = voter["process"].poll()
            require(code is None, f"voter slot {voter['slot']} exited with {code}")
            status, _ = request(f"http://127.0.0.1:{voter['ingress']}/observe", self.secrets["token"])
            if status == 200 or status is not None and not ready:
                return
            require(time.monotonic() < deadline, f"voter slot {voter['slot']} did not open its ingress")
            time.sleep(0.25)

    def deploy(self, slots, voter_sha256, execution, timeout=300):
        self.store_config = self.start_rustfs()
        self.configure(slots)
        self.provision()
        deadline = time.monotonic() + timeout
        # A managed voter roots its cold boot in the fleet catalog with a
        # compare-and-swap, so voters start one at a time: each opens its
        # ingress only after its boot is rooted.
        for voter in self.voters:
            self.start(voter)
            self.wait(voter, deadline, ready=False)
        for voter in self.voters:
            self.wait(voter, deadline, ready=True)
        processes = [development_process(execution, voter["slot"], voter["process"].pid, voter["started_ns"],
                                         voter["disk"], voter_sha256) for voter in self.voters]
        slots = [{"slot": voter["slot"], "role": "voter", "process": process["id"], "endpoints": {
            "public": f"http://127.0.0.1:{voter['public']}",
            "command": f"http://127.0.0.1:{voter['ingress']}",
            "observation": f"http://127.0.0.1:{voter['ingress']}/observe",
            "peer": f"127.0.0.1:{voter['internal']}"}} for voter, process in zip(self.voters, processes)]
        return processes, slots, {"container": None, **self.store_config}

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


def source_revision(repository=ROOT):
    revision = subprocess.run(["git", "rev-parse", "HEAD"], cwd=repository, check=True,
                              capture_output=True, text=True).stdout.strip()
    dirty = bool(subprocess.run(["git", "status", "--porcelain", "--untracked-files=no"], cwd=repository,
                                check=True, capture_output=True, text=True).stdout.strip())
    return revision, dirty


def record_attempt(report, attempt):
    path = report / "attempts.json"
    attempts = json.loads(path.read_text()) if path.exists() else []
    attempts.append(attempt)
    write_json(path, attempts)


def check_cells(report, directory, contexts, development):
    checks = {}
    for context in contexts:
        try:
            result = coverage.check_run(report, report / context, directory / "output.log",
                                        development=development)
            checks[context] = {"passed": True, **result}
        except (OSError, ValueError, KeyError, TypeError) as error:
            checks[context] = {"passed": False, "error": str(error)}
    return checks


def run_execution(args, report, planned, binaries, revision, dirty):
    """Run one planned execution on the development platform and check every cell."""
    require(planned["scenario"] in SLOTS, f"No slot plan for {planned['scenario']}")
    require(planned["deployment"]["backend"] == "cell-group-raft", "Compatibility cells need their own slot plans")
    slots, initial = SLOTS[planned["scenario"]]
    require(slots == initial, "This platform starts every slot before the test; standby slots are not delivered")
    ident = execution_id(report, planned["name"], args.private.resolve())
    private = args.private.resolve() / ident
    platform = Development(private, report / "binaries/native/voter", args.rustfs,
                           planned["deployment"]["namespace"], planned["deployment"], args.voter_log)
    attempt = {"execution": ident, "name": planned["name"], "platform": platform.name, "case": planned["case"],
               "cells": [cell["cell"] for cell in planned["cells"]], "source_revision": revision,
               "dirty_source": dirty, "evidence": False, "passed": False}
    directory = report / "executions" / ident
    started = time.monotonic()
    try:
        processes, slot_records, rustfs = platform.deploy(slots, binaries["voter"], ident)
        plan_path, contexts = write_plan(report, ident, planned, platform.name, revision, binaries,
                                         processes, slot_records, rustfs)
        secret_dir = private / "secrets"
        platform.write_secrets(secret_dir)
        environment = {"PATH": os.environ.get("PATH", ""), "CELLAR_PRIMITIVE_PLAN": str(plan_path),
                       "CELLAR_PRIMITIVE_REPORT": str(report), "CELLAR_PRIMITIVE_SECRETS": str(secret_dir),
                       "RUST_BACKTRACE": "1"}
        argv = ["binaries/native/test", planned["case"], "--exact", "--test-threads=1", "--nocapture"]
        # libtest's status lines and the evidence markers are the command's
        # standard output, which the verifier reads intact. Diagnostics and
        # failures go to standard error, kept beside it.
        try:
            completed = subprocess.run(argv, cwd=report, env=environment, capture_output=True,
                                       timeout=args.timeout)
            output, errors, code = completed.stdout, completed.stderr, completed.returncode
        except subprocess.TimeoutExpired as error:
            output, errors, code = error.stdout or b"", (error.stderr or b"") + b"\ntest deadline expired\n", None
        for name, data in (("output.log", output), ("stderr.log", errors)):
            (directory / name).write_text(redact(data.decode(errors="replace"), platform.secret_values()))
        attempt.update(argv=argv, exit_code=code)
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        attempt["error"] = redact(str(error), platform.secret_values())
        contexts = []
    finally:
        attempt["voter_exits"] = platform.stop()
        attempt["seconds"] = round(time.monotonic() - started, 1)
    if contexts and attempt.get("exit_code") == 0:
        attempt["checks"] = check_cells(report, directory, contexts, development=True)
        attempt["passed"] = all(check["passed"] for check in attempt["checks"].values())
    if directory.exists():
        write_json(directory / "attempt.json", attempt)
    record_attempt(report, attempt)
    return attempt


def interrupted(signum, _frame):
    # Unwind through each execution's `finally`, which stops its processes. A
    # backgrounded runner can inherit an ignored SIGINT, so SIGTERM does too.
    raise KeyboardInterrupt(f"signal {signum}")


def main():
    for number in (signal.SIGINT, signal.SIGTERM):
        signal.signal(number, interrupted)
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=("plan", "run"))
    parser.add_argument("--entry", action="append", help="limit to these inventory entries")
    parser.add_argument("--scenario", action="append", help="limit to these scenarios")
    parser.add_argument("--namespace", action="append", choices=("managed", "unmanaged", "ordinary"))
    parser.add_argument("--only", action="append", help="run: only these planned execution names")
    parser.add_argument("--platform", choices=("development",), help="run: development is the only platform yet")
    parser.add_argument("--report", type=Path, help="run: the report root")
    parser.add_argument("--private", type=Path, help="run: private per-execution state, outside the report")
    parser.add_argument("--voter", type=Path, help="run: the representative application's voter executable")
    parser.add_argument("--cli", type=Path, help="run: the compiled cellar CLI")
    parser.add_argument("--test", type=Path, help=f"run: the {TEST} test executable")
    parser.add_argument("--rustfs", default=shutil.which("rustfs") or "rustfs", help="run: native RustFS server")
    parser.add_argument("--timeout", type=int, default=1800, help="run: seconds for each test command")
    parser.add_argument("--voter-log", default="warn", help="run: the voters' RUST_LOG filter")
    args = parser.parse_args()
    try:
        executions = plan(load_inventory(), args.entry, args.scenario, args.namespace)
        if args.command == "plan":
            print(json.dumps({"executions": len(executions),
                              "cells": sum(len(execution["cells"]) for execution in executions),
                              "names": [execution["name"] for execution in executions]}, indent=2))
            return 0
        require(args.platform == "development", "run needs --platform development")
        require(all(value is not None for value in (args.report, args.private, args.voter, args.cli, args.test)),
                "run needs --report, --private, --voter, --cli and --test")
        report, private = args.report.resolve(), args.private.resolve()
        require(not private.is_relative_to(report) and not report.is_relative_to(private),
                "Keep private state outside the report root")
        if args.only:
            executions = [execution for execution in executions if execution["name"] in args.only]
            require(len(executions) == len(set(args.only)), "Unknown planned execution name")
        require(executions, "No planned execution selected")
        report.mkdir(parents=True, exist_ok=True)
        binaries = stage_binaries(report, args.voter, args.cli, args.test)
        revision, dirty = source_revision()
        failed = 0
        for planned in executions:
            attempt = run_execution(args, report, planned, binaries, revision, dirty)
            failed += not attempt["passed"]
            print(json.dumps({key: attempt.get(key) for key in ("execution", "passed", "exit_code", "seconds",
                                                                 "error")}), flush=True)
        print(json.dumps({"executions": len(executions), "failed": failed, "platform": "development",
                          "evidence": False}))
        return 1 if failed else 0
    except (OSError, ValueError, RunnerError, subprocess.SubprocessError) as error:
        print(f"primitive runner: {error}", file=sys.stderr)
        return 1
    except KeyboardInterrupt as error:
        print(f"primitive runner: stopped by {error}", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
