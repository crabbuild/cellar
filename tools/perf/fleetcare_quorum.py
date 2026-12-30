#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Keep a private three-voter FleetCare lab on fleet-managed Raft cell groups
at quorum durability, with the bundled console served by the first voter.

The first `up` provisions the fleet, starts the voters one at a time, admits
each voter's capacity and creates every namespace's first group through the
compiled operator CLI, then seeds the sample inventory. Later runs resume the
retained disks, bucket and fleet catalog.
"""

import argparse
import fcntl
import hashlib
import json
import os
import secrets
import subprocess
import time
import urllib.error
import urllib.request

from fleetcare import ROOT
from fleetcare_console import Lab, available_port, private_file
from fleetcare_populate import populate
from fleetcare_reclamation import run_reclamation
from run import create_bucket

NETWORK, SUBNET = "fleetcare-quorum", "172.31.77.0/24"
STORE_IP, TECHNICIAN_IP = "172.31.77.10", "172.31.77.11"
BUCKET = "fleetcare-quorum"
PREFIX = "run"
CONSOLE = 4174
PUBLIC, INTERNAL, OPERATIONS = 8080, 8081, 8082
CONTROL, DATA, QUERY = 7101, 7102, 7103
NODES = (1, 2, 3)
RETAINED = ("profile", "backend", "node_cpus", "node_memory_gib", "node_disk_gib", "manifest_pages")
DEFAULTS = {"profile": "smoke", "backend": "docker-desktop", "node_cpus": 2, "node_memory_gib": 4,
            "node_disk_gib": 20, "manifest_pages": 262_144}


def node_ip(node):
    return f"172.31.77.{20 + node}"


def name(node):
    return f"fleetcare-quorum-node{node}"


def hex16(byte):
    return f"{byte:02x}" * 16


def call(url, token, body=None, timeout=10):
    """One authenticated operations call. Returns (status, JSON) or (None, None)."""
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


class Quorum(Lab):
    def __init__(self, args):
        args.durability = None
        super().__init__(args)
        self.directory = ROOT / ".cellule/fleetcare-quorum"
        self.directory.mkdir(parents=True, exist_ok=True)
        self.directory.chmod(0o700)
        self.state_path = self.directory / "lab.json"
        self.vm_root = self.vm_root.rsplit("/", 1)[0] + "/fleetcare-quorum"
        self.config = self.directory / "config"
        self.operator = self.directory / "operator"

    def configure(self):
        requested = {key: getattr(self.args, key) for key in RETAINED}
        if self.state_path.exists():
            state = self.state()
            state.setdefault("manifest_pages", DEFAULTS["manifest_pages"])
            changed = [key for key in RETAINED if requested[key] is not None and requested[key] != state[key]]
            if changed or (self.args.port is not None and state["port"] != self.args.port):
                raise RuntimeError("Use the existing lab's --port and " + ", ".join(
                    f"--{key.replace('_', '-')} {state[key]}" for key in changed) + "; retained state cannot be reconfigured")
            return state
        state = {**{key: DEFAULTS[key] if value is None else value for key, value in requested.items()},
                 "port": self.args.port or 4274,
                 "access": "fleetcare-" + secrets.token_hex(8), "secret": secrets.token_hex(32),
                 "app_token": secrets.token_hex(32), "operator_token": secrets.token_hex(32),
                 "version_key": secrets.token_hex(32),
                 "voters": [{"node": secrets.token_hex(16), "disk": secrets.token_hex(16)} for _ in NODES],
                 "provisioned": False, "admitted": False, "seeded": False}
        self.save(state)
        return state

    def write_configuration(self, state):
        self.config.mkdir(exist_ok=True)
        self.config.chmod(0o700)
        private_file(self.config / "operator-token", state["operator_token"] + "\n")
        private_file(self.config / "version-key", state["version_key"] + "\n")
        private_file(self.directory / "dashboard-token.txt", state["operator_token"] + "\n")
        voters = [{"node": voter["node"], "disk": voter["disk"], "label": f"quorum-node{node}",
                   "control": f"{node_ip(node)}:{CONTROL}", "data": f"{node_ip(node)}:{DATA}",
                   "query": f"{node_ip(node)}:{QUERY}"} for node, voter in zip(NODES, state["voters"])]
        for slot, node in enumerate(NODES):
            config = {"format": 1, "slot": slot, "token": "/config/operator-token",
                      "version_key": "/config/version-key",
                      "tls": {"ca": "/opt/cellule/tls/ca.der", "certificate": "/opt/cellule/tls/server.der",
                              "key": "/opt/cellule/tls/key.der"},
                      "store": {"endpoint": f"http://{STORE_IP}:9000", "bucket": BUCKET, "prefix": PREFIX},
                      "operations": f"0.0.0.0:{OPERATIONS}", "voters": voters,
                      "manifest_pages": state["manifest_pages"]}
            if slot == 0:
                config["console"] = {"listen": f"0.0.0.0:{CONSOLE}", "state": "/data/console",
                                     "assets": "/opt/cellule/console",
                                     "origins": [f"http://127.0.0.1:{state['port']}",
                                                 f"http://localhost:{state['port']}"]}
            private_file(self.config / f"voter-{node}.json", json.dumps(config, indent=2) + "\n")

    def application_env(self, state, extra):
        return {"AWS_ACCESS_KEY_ID": state["access"], "AWS_SECRET_ACCESS_KEY": state["secret"],
                "AWS_REGION": "us-east-1", "AWS_EC2_METADATA_DISABLED": "true",
                "FLEETCARE_TOKEN": state["app_token"], "FLEETCARE_PROFILE": state["profile"],
                "FLEETCARE_ASYNC": "1", "FLEETCARE_SIMULATOR": "http://technician:8080",
                "RUST_LOG": os.environ.get("FLEETCARE_QUORUM_LOG", "warn"),
                **extra}

    def config_mount(self):
        return ["--mount", f"type=bind,src={self.config},dst=/config,readonly"]

    def network(self):
        networks = self.docker("network", "ls", "--format", "{{.Name}}").splitlines()
        if NETWORK not in networks:
            self.docker("network", "create", "--subnet", SUBNET, NETWORK)

    def store(self, state):
        env = self.env_file("store", {"RUSTFS_ACCESS_KEY": state["access"], "RUSTFS_SECRET_KEY": state["secret"],
                                      "RUSTFS_CONSOLE_ENABLE": "false", "RUSTFS_OBS_LOGGER_LEVEL": "warn"})
        self.ensure_container("fleetcare-quorum-store", "--network", NETWORK, "--ip", STORE_IP,
                              "--cpus", "1", "--memory", "2g", "--memory-swap", "2g", "--env-file", env,
                              "--publish", f"127.0.0.1:{state['port'] + 10}:9000",
                              "--mount", "type=volume,src=fleetcare-quorum-store,dst=/data", self.store_image, "/data")
        url = f"http://127.0.0.1:{state['port'] + 10}"
        self.wait(url + "/health")
        deadline = time.monotonic() + 90
        while True:
            try:
                create_bucket(url, BUCKET, state["access"], state["secret"])
                return
            except urllib.error.HTTPError as error:
                body = error.read().decode()
                if error.code == 409 and "BucketAlreadyOwnedByYou" in body:
                    return
                if error.code != 503 or time.monotonic() >= deadline:
                    raise RuntimeError(f"Bucket creation failed: HTTP {error.code}") from error
                time.sleep(1)

    def provision(self, state):
        print("Provisioning the fleet, its namespaces and three voters", flush=True)
        env = self.env_file("provision", self.application_env(state, {"FLEETCARE_RAFT": "/config/voter-1.json"}))
        output = self.docker("run", "--rm", "--network", NETWORK, "--env-file", env, *self.config_mount(),
                             "--cpus", "1", "--memory", "1g", "--entrypoint", "fleetcare-raft", self.image, "provision")
        private_file(self.directory / "provision.log", output + "\n")
        state["provisioned"] = True
        self.save(state)

    def start(self, state, node):
        cpus, memory = state["node_cpus"], state["node_memory_gib"]
        env = self.env_file(f"node{node}", self.application_env(state, {
            "FLEETCARE_RAFT": f"/config/voter-{node}.json", "CELLULE_NODE": f"quorum-node{node}",
            "CELLULE_TOKIO_THREADS": str(cpus), "CELLULE_SHUTDOWN_TOTAL_MS": "120000",
            "CELLULE_SHUTDOWN_REPORT_JSON": "1"}))
        publish = ["--publish", f"127.0.0.1:{state['port'] + node}:{PUBLIC}",
                   "--publish", f"127.0.0.1:{state['port'] + 3 + node}:{OPERATIONS}"]
        if node == 1:
            publish += ["--publish", f"127.0.0.1:{state['port']}:{CONSOLE}"]
        self.ensure_container(name(node), "--network", NETWORK, "--ip", node_ip(node),
            "--network-alias", f"quorum-node{node}", "--cpus", str(cpus), "--memory", f"{memory}g",
            "--memory-swap", f"{memory}g", "--read-only", "--tmpfs", "/tmp:rw,size=64m",
            "--ulimit", "nofile=65536:65536", "--env-file", env, *publish, *self.config_mount(),
            "--mount", f"type=bind,src={self.vm_root}/node{node},dst=/data",
            "--entrypoint", "fleetcare-raft", self.image,
            "--data-dir", "/data/node", "--listen", f"0.0.0.0:{PUBLIC}", "--internal-listen", f"0.0.0.0:{INTERNAL}",
            "--advertise", f"{node_ip(node)}:{INTERNAL}", "--bucket", f"s3://{BUCKET}/{PREFIX}/node", "--endpoint", f"http://{STORE_IP}:9000",
            "--region", "us-east-1", restart="no" if self.desktop else "unless-stopped")

    def operations(self, state, node, path, body=None, timeout=10):
        return call(f"http://127.0.0.1:{state['port'] + 3 + node}{path}", state["operator_token"], body, timeout)

    def wait_voter(self, state, node, ready, timeout=900):
        """Wait until the voter's operations listener answers, or answers 200 when `ready`."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            running = self.docker("inspect", "--format", "{{.State.Running}}", name(node))
            if running != "true":
                raise RuntimeError(f"{name(node)} exited; inspect docker logs {name(node)} in context {self.context}")
            status, _ = self.operations(state, node, "/observe")
            if status == 200 or (status is not None and not ready):
                return
            time.sleep(1)
        raise RuntimeError(f"{name(node)} did not {'serve its groups' if ready else 'open its operations listener'}")

    def cli(self, state, *args, attempts=8):
        """The compiled operator CLI against the first voter's operator API.

        Every mutation names its request identity and expected revision, so a
        failed call is replayed exactly and returns the original admission.
        """
        env = self.env_file("operator", {"CELLULE_ADMIN_TOKEN": state["operator_token"]})
        argv = ["raft", "fleet", *args, "--fleet", "fleetcare", "--admin-url", f"http://{node_ip(1)}:{CONSOLE}", "--json"]
        if state.get("catalog_id"):
            argv += ["--catalog-id", state["catalog_id"]]
        failure = ""
        for attempt in range(attempts):
            result = subprocess.run(
                ["docker", "--context", self.context, "run", "--rm", "--network", NETWORK, "--env-file", env,
                 "--mount", f"type=bind,src={self.operator},dst=/operator,readonly",
                 "--entrypoint", "cellule", self.image, *argv], text=True, capture_output=True)
            if result.returncode == 0:
                return json.loads(result.stdout)
            failure = (result.stderr or result.stdout).strip()[-600:]
            time.sleep(min(0.5 * 2 ** attempt, 5))
        raise RuntimeError(f"cellule raft fleet {' '.join(args[:2])} failed: {failure}")

    def put(self, file, value):
        self.operator.mkdir(exist_ok=True)
        private_file(self.operator / file, json.dumps(value))
        (self.operator / file).chmod(0o644)
        return f"/operator/{file}"

    def capacity(self, state, index, node, revision):
        record = {"container": name(node), "cpu_millis": 1000 * state["node_cpus"],
                  "memory_bytes": state["node_memory_gib"] * 1024**3}
        digest = hashlib.sha256(json.dumps(record, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        status, attestation = self.operations(state, node, "/capacity", {
            "revision": revision, "cpu_millis": record["cpu_millis"], "memory_bytes": record["memory_bytes"],
            "memory_swap_disabled": True, "used_memory_bytes": 64 * 1024**2, "used_durable_bytes": 1024**2,
            "evidence_sha256": digest, "evidence_reference": f"docker:{name(node)}"}, timeout=90)
        if status != 200:
            raise RuntimeError(f"{name(node)} returned no capacity attestation ({status})")
        return self.put(f"capacity-{index}.json", attestation)

    def admit(self, state):
        """Qualify and activate each voter, then create every namespace's first group."""
        print("Admitting voter capacity and creating first groups", flush=True)
        self.operator.mkdir(exist_ok=True)
        status = self.cli(state, "status")
        state["catalog_id"] = status["catalog_id"]
        self.save(state)
        for index, (node, voter) in enumerate(zip(NODES, state["voters"])):
            attestation = self.capacity(state, index, node, self.cli(state, "status")["observed_revision"])
            for offset, verb in enumerate(("qualify", "activate")):
                revision = self.cli(state, "status")["observed_revision"]
                self.cli(state, "nodes", verb, voter["node"], "--attestation", attestation,
                         "--operation-id", hex16(0xa0 + 2 * index + offset), "--expected-revision", str(revision))
        _, plan = self.operations(state, 1, "/plan")
        if not plan:
            raise RuntimeError("The first voter returned no namespace plan")
        voters = [{"node_id": voter["node"], "member_id": index + 1} for index, voter in enumerate(state["voters"])]
        for index, namespace in enumerate(plan["namespaces"]):
            tag = 0xc0 + 6 * index
            standby = self.cli(state, "first-group", "standby", namespace["namespace_id"])["standby"]
            revision = self.cli(state, "status")["observed_revision"]
            setup = {"reservation": {"catalog_id": state["catalog_id"], "namespace_id": namespace["namespace_id"],
                                     "standby": standby, "request_id": hex16(tag), "operation_id": hex16(tag + 1),
                                     "expected_revision": revision, "publication_id": hex16(tag + 2),
                                     "group_id": namespace["group_id"], "incarnation_id": namespace["incarnation_id"],
                                     "creation_id": namespace["creation_id"], "voters": voters},
                     "publication": {"request_id": hex16(tag + 3), "expected_revision": revision + 1},
                     "archive": {"request_id": hex16(tag + 4), "expected_revision": revision + 2}}
            applied = self.cli(state, "first-group", "apply", namespace["namespace_id"], "--plan",
                               self.put(f"first-group-{namespace['name']}.json", setup))
            if applied["archive"]["stage"] != "archive_initialized":
                raise RuntimeError(f"The {namespace['name']} first group was not archived")
            print(f"  {namespace['name']}: first group {namespace['group_id'][:8]} created", flush=True)
        state["admitted"] = True
        self.save(state)

    def client(self, state, action):
        config = {"action": action, "urls": [f"http://{node_ip(node)}:{PUBLIC}" for node in NODES],
                  "token": state["app_token"], "manifest": "/results/manifest.json",
                  "ledger": "/results/seed.jsonl", "report": f"/results/{action}.json", "concurrency": 4}
        file = self.directory / "client.json"
        private_file(file, json.dumps(config))
        client = "fleetcare-quorum-client"
        if client in self.docker("ps", "-a", "--format", "{{.Names}}").splitlines():
            if self.docker("inspect", "--format", "{{.State.Running}}", client) == "true":
                raise RuntimeError("A seed/audit client is already running")
            self.docker("rm", client)
        self.docker("run", "-d", "--name", client, "--network", NETWORK, "--cpus", "1", "--memory", "1g",
                    "--mount", f"type=bind,src={file},dst=/config/client.json,readonly",
                    "--mount", "type=volume,src=fleetcare-quorum-results,dst=/results",
                    "--entrypoint", "fleetcare-load", self.image, "/config/client.json")
        code = self.docker("wait", client)
        logs = subprocess.run(["docker", "--context", self.context, "logs", client],
                                            text=True, capture_output=True, check=True)
        private_file(self.directory / f"{action}.log", logs.stdout + logs.stderr)
        if code != "0":
            raise RuntimeError(f"{action} failed; see {self.directory / f'{action}.log'}")
        self.docker("cp", f"{client}:/results/{action}.json", str(self.directory / f"{action}.json"))

    def up(self):
        state = self.configure()
        cpus, memory = state["node_cpus"], state["node_memory_gib"]
        if self.desktop:
            info = json.loads(self.docker("info", "--format", "{{json .}}"))
            if info["NCPU"] < 3 * cpus + 2 or info["MemTotal"] < (3 * memory + 3) * 1024**3:
                raise RuntimeError(f"Docker Desktop needs at least {3 * cpus + 2} CPUs and {3 * memory + 3} GiB memory")
        else:
            self.run("colima", "start", self.profile, "--activate=false", "--cpu", str(max(6, 3 * cpus + 3)),
                     "--memory", str(max(10, 3 * memory + 4)), "--disk", str(max(40, 3 * state["node_disk_gib"] + 28)))
        if not self.args.no_build:
            self.build()
        existing = set(self.docker("ps", "-a", "--format", "{{.Names}}").splitlines())
        # Retained containers already publish this lab's ports.
        if not existing.intersection({name(node) for node in NODES} | {"fleetcare-quorum-store"}):
            state["port"] = available_port(state["port"], self.args.port is None)
            self.save(state)
        self.disks(state)
        self.network()
        self.write_configuration(state)
        self.store(state)
        self.ensure_container("fleetcare-quorum-technician", "--network", NETWORK, "--ip", TECHNICIAN_IP,
                              "--network-alias", "technician", "--cpus", "0.25", "--memory", "128m",
                              "--memory-swap", "128m", "--entrypoint", "python3", self.image,
                              "/usr/local/bin/fleetcare-simulator.py")
        if not state["provisioned"]:
            self.provision(state)
        # A managed voter roots its boot in the fleet catalog with a
        # compare-and-swap, so voters start one at a time.
        for node in NODES:
            print(f"Starting {name(node)}", flush=True)
            self.start(state, node)
            self.wait_voter(state, node, ready=False)
        if not state["admitted"]:
            self.admit(state)
        for node in NODES:
            self.wait_voter(state, node, ready=True)
        self.wait(f"http://127.0.0.1:{state['port']}/api/v1/session",
                  {"Authorization": f"Bearer {state['operator_token']}"})
        if not state["seeded"]:
            print(f"Seeding {state['profile']} sample inventory", flush=True)
            self.client(state, "seed")
            state["seeded"] = True
            self.save(state)
        self.status()

    def status(self):
        state = self.state()
        rows = self.docker("ps", "-a", "--filter", "name=fleetcare-quorum",
                           "--format", "table {{.Names}}\t{{.Status}}\t{{.Ports}}")
        print(rows)
        print(f"\nConsole: http://127.0.0.1:{state['port']}\nDocker context: {self.context}")
        print(f"Login token: {self.directory / 'dashboard-token.txt'}")
        print(f"Voters: 3 × {state['node_cpus']} vCPU / {state['node_memory_gib']} GiB RAM / "
              f"{state['node_disk_gib']} GiB private ext4 disk; Raft cell groups at quorum durability")

    def populate(self, run, samples, orders):
        state = self.state()
        if not state["seeded"]:
            raise RuntimeError("Run up first; the lab has no seeded inventory")
        # A run label keeps its timeline, so a rerun replays identical commands.
        runs_path = self.directory / "populate-runs.json"
        runs = json.loads(runs_path.read_text()) if runs_path.exists() else {}
        base_ms = runs.setdefault(run, int(time.time() * 1000))
        runs_path.write_text(json.dumps(runs, indent=2))
        urls = [f"http://127.0.0.1:{state['port'] + node}" for node in NODES]
        report = populate(urls, state["app_token"], run, base_ms, samples, orders)
        (self.directory / "populate.json").write_text(json.dumps(report, indent=2))
        print(json.dumps(report, indent=2))
        print(f"Report saved to {self.directory / 'populate.json'}")

    def stop(self):
        running = self.docker("ps", "--format", "{{.Names}}").splitlines()
        for container in ["fleetcare-quorum-client", *[name(node) for node in reversed(NODES)],
                          "fleetcare-quorum-technician", "fleetcare-quorum-store"]:
            if container in running:
                self.docker("stop", "--time", "150" if "node" in container else "30", container)
        print("Lab stopped; run up --no-build to resume retained data")

    def reclaim_test(self, run):
        report = self.directory / f"reclamation-{run}.json"
        run_reclamation(self, self.state(), run, NODES, name,
                        lambda value: private_file(report, json.dumps(value, indent=2) + "\n"))
        print(f"Report saved to {report}")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=["up", "status", "stop", "audit", "populate", "reclaim-test"])
    parser.add_argument("--run", default="r1", help="populate or reclamation label (default r1)")
    parser.add_argument("--samples", type=int, default=12, choices=range(1, 101), metavar="1..100",
                        help="telemetry samples per device for populate (default 12)")
    parser.add_argument("--orders", type=int, default=6, choices=range(1, 51), metavar="1..50",
                        help="work orders per book for populate (default 6)")
    # One group per namespace holds 1,024 cells, which fits the smoke profile.
    parser.add_argument("--profile", choices=["smoke"], help="sample inventory (default smoke)")
    parser.add_argument("--port", type=int, help="console port; voters use the next ten (default 4274)")
    parser.add_argument("--no-build", action="store_true")
    parser.add_argument("--backend", choices=["colima", "docker-desktop"], help="default docker-desktop")
    parser.add_argument("--node-cpus", type=int, choices=[1, 2], help="CPUs per voter (default 2)")
    parser.add_argument("--node-memory-gib", type=int, choices=[2, 4], help="memory per voter (default 4)")
    parser.add_argument("--node-disk-gib", type=int, choices=range(4, 65), metavar="4..64",
                        help="private ext4 disk per voter (default 20)")
    parser.add_argument("--manifest-pages", type=int, metavar="512..262144",
                        help="per-group page limit for a new lab (default 262144)")
    parser.add_argument("--image-mirror", help="registry host mirroring Docker Hub images")
    parser.add_argument("--prebuilt-console", action="store_true",
                        help="package the existing packages/console/dist instead of running npm in Docker")
    parser.add_argument("--cargo-vendor", metavar="DIR", help="build offline from `cargo vendor --locked DIR` output")
    parser.add_argument("--build-jobs", type=int, default=4, choices=range(1, 17), metavar="1..16")
    args = parser.parse_args()
    if args.port is not None and not 1024 <= args.port <= 65525:
        parser.error("port must be in 1024..65525 (reserves the next ten ports)")
    if args.manifest_pages is not None and not 512 <= args.manifest_pages <= 262_144:
        parser.error("manifest pages must be in 512..262144")
    if not (args.run.isascii() and args.run.isalnum() and len(args.run) <= 12):
        parser.error("run label must be 1–12 ASCII letters or digits")
    state_path = ROOT / ".cellule/fleetcare-quorum/lab.json"
    if args.backend is None:
        args.backend = json.loads(state_path.read_text()).get("backend", "docker-desktop") \
            if state_path.exists() else "docker-desktop"
    lab = Quorum(args)
    if args.action == "status":
        lab.status()
        return
    with (lab.directory / "lock").open("w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise RuntimeError("Another lab operation is running") from error
        if args.action == "up":
            lab.up()
        elif args.action == "stop":
            lab.stop()
        elif args.action == "populate":
            lab.populate(args.run, args.samples, args.orders)
        elif args.action == "reclaim-test":
            lab.reclaim_test(args.run)
        else:
            lab.client(lab.state(), "audit")
            print(f"Audit saved to {lab.directory / 'audit.json'}")


if __name__ == "__main__":
    main()
