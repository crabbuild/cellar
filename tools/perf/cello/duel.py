# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Compare every data primitive on Cellule and Cello fleets that run side by side.

Three servers each run one process of every fleet. The client loads one fleet
at a time, in short slices and in a random order, so that a busy host slows
every fleet alike. Compare fleets within a block, never across blocks.
"""

import argparse
import base64
import json
import math
import os
import secrets
import shutil
import signal
import socket
import statistics
import subprocess as sp
import sys
import tarfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from analyze import SERVERS, checksum, ready
from lab import ARCHIVES, GUESTS, ROOT, command

# Each case runs with one client through the owner, for latency, and with many
# clients that enter through every server in turn, for throughput.
CASES = {
    "counter": 24,
    "counter-get": 24,
    "hot": 16,
    "wide": 24,
    "wide-get": 24,
    "create": 24,
    "cellkv-put": 24,
    "cellkv-get": 24,
    "cellsql-post": 24,
    "cellsql-get": 24,
    "kv-put": 24,
    "kv-hot": 16,
    "kv-get": 24,
    "sql-put": 24,
    "sql-hot": 16,
    "sql-get": 24,
    "sql-batch": 24,
    "sql-find": 24,
    "queue": 24,
    "workflow": 24,
    "alarm": 24,
    "blob-put": 24,
    "blob-get": 24,
}
# A read case needs the values of its write case.
NEEDS = {
    "counter-get": "counter",
    "cellkv-get": "cellkv-put",
    "cellsql-get": "cellsql-post",
    "kv-get": "kv-put",
    "sql-get": "sql-put",
    "sql-find": "sql-batch",
    "blob-get": "blob-put",
}


class Lab:
    """Four guests, one store and their secrets, kept between runs."""

    def __init__(self, home):
        self.home = Path(home).resolve()
        self.env = dict(os.environ, LIMA_HOME=str(self.home))
        state = self.home / "lab.json"
        self.state = json.loads(state.read_text()) if state.exists() else {}

    def save(self):
        path = self.home / "lab.json"
        path.touch(0o600)
        path.write_text(json.dumps(self.state, indent=2) + "\n")

    def guest(self, node, script, **kwargs):
        config = self.home / node / "ssh.config"
        return command("ssh", "-F", config, "lima-" + node, script, **kwargs)

    def copy(self, node, *files):
        config = self.home / node / "ssh.config"
        command("scp", "-q", "-F", config, "-r", *files, "lima-" + node + ":")

    def each(self, run, nodes=SERVERS):
        with ThreadPoolExecutor(len(nodes)) as pool:
            return dict(zip(nodes, pool.map(run, nodes)))

    def s3(self, path, method="GET", timeout="10"):
        user = f'user = "{self.state["access"]}:{self.state["secret"]}"\n'
        url = f"http://127.0.0.1:{self.state['port']}/{path}"
        options = ["-qfs", "-m", timeout, "-K", "-", "-X", method]
        sign = ["--aws-sigv4", "aws:amz:us-east-1:s3"]
        return command("curl", *options, *sign, url, input=user)

    def members(self, bucket):
        result = {}
        for node in SERVERS:
            data = json.loads(self.s3(f"{bucket}/nodes/{node}.json"))["log"]
            result[node] = {k: data.get(k) for k in ("state", "epoch", "ensemble")}
        return result

    def store(self):
        return Path(self.state.get("store", self.home)) / "_store"

    def up(self, archives, store=None):
        self.home.mkdir(mode=0o700)
        for name, (url, sha, member) in ARCHIVES.items():
            local = "esbuild.tgz" if name == "esbuild" else Path(url).name
            path = archives / local
            if checksum(path) != sha:
                raise ValueError(f"Bad checksum for {path}")
            with tarfile.open(path) as tar:
                (self.home / name).write_bytes(tar.extractfile(member).read())
            (self.home / name).chmod(0o700)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        self.state = {
            "access": secrets.token_hex(8),
            "secret": secrets.token_hex(20),
            "port": port,
            "ips": {},
            "store": str((store or self.home).resolve()),
        }
        self.store().mkdir()
        server = sp.Popen(
            ["rustfs", "server", self.store()],
            stdout=(self.home / "store.log").open("w"),
            stderr=sp.STDOUT,
            start_new_session=True,
            env=dict(
                os.environ,
                RUSTFS_ACCESS_KEY=self.state["access"],
                RUSTFS_SECRET_KEY=self.state["secret"],
                RUSTFS_ADDRESS=f"127.0.0.1:{port}",
                RUSTFS_CONSOLE_ENABLE="false",
            ),
        )
        self.state["store_pid"] = server.pid
        self.save()
        # Booting several guests at once overloads a shared Mac.
        for node in GUESTS:
            print("Starting", node, flush=True)
            command(
                "limactl",
                "start",
                "--tty=false",
                "--name=" + node,
                ROOT / "fleet.yaml",
                env=self.env,
            )
        keys = f"""export AWS_ACCESS_KEY_ID={self.state["access"]}
export AWS_SECRET_ACCESS_KEY={self.state["secret"]}
export AWS_REGION=us-east-1
export CELLULE_PERF_PEER_KEY={base64.b64encode(secrets.token_bytes(32)).decode()}
export CELLO_OPERATOR_TOKEN={secrets.token_hex(32)}
"""
        for node in GUESTS:
            ip, gateway, cpus, memory, disk = self.guest(
                node,
                """
                hostname -I | awk '{print $1}'
                getent ahostsv4 host.lima.internal | head -1 | awk '{print $1}'
                nproc
                awk '/MemTotal/{print $2}' /proc/meminfo
                lsblk -bndro SIZE /dev/vda
                """,
            ).split()
            if (int(cpus), int(disk)) != (2, 20 * 2**30) or int(memory) > 4 * 2**20:
                raise ValueError(f"Unexpected resources on {node}")
            self.state["ips"][node] = ip
            path = self.home / "keys"
            path.touch(0o600)
            path.write_text(keys + f"endpoint=http://{gateway}:{port}\n")
            if node != "n4":
                self.copy(node, path, self.home / "cello", self.home / "esbuild")
        self.save()

    def push(self, binaries):
        """Copy server binaries, and the current client, scripts and app."""
        client = self.home / "duel"
        target = dict(os.environ, GOOS="linux", GOARCH="arm64", CGO_ENABLED="0")
        command(
            "go", "build", "-trimpath", "-o", client, ROOT / "duel.go", env=target
        )
        files = [client]
        for name, source in binaries.items():
            shutil.copyfile(source, self.home / name)
            (self.home / name).chmod(0o700)
            files.append(self.home / name)
            self.state.setdefault("binaries", {})[name] = checksum(self.home / name)
        self.guest("n4", "rm -f duel")
        self.copy("n4", client)

        def install(node):
            app = ROOT / "primitives"
            old = " ".join(f.name for f in [*files, app])
            self.guest(node, f"pkill -x duel; rm -rf {old}")
            self.copy(node, *files, app, ROOT / "duel.sh")

        self.each(install)
        self.save()

    def down(self):
        for node in reversed(GUESTS):
            sp.run(["limactl", "delete", "--force", node], env=self.env, check=False)
        pid = self.state.get("store_pid")
        if pid and str(self.store()) in sp.run(
            ["ps", "-o", "args=", "-p", str(pid)], capture_output=True, text=True
        ).stdout:
            os.kill(pid, signal.SIGTERM)
        shutil.rmtree(self.store(), ignore_errors=True)
        shutil.rmtree(self.home)


def host_sample():
    fields = command("sysctl", "-n", "vm.loadavg", "vm.swapusage").split()
    swap = float(fields[10].removesuffix("M"))
    return {"time": time.time(), "load1": float(fields[1]), "swap_mb": swap}


def run(lab, args):
    run_id = secrets.token_hex(3)
    everything = [n for n in CASES if args.idle or not n.startswith("wide")]
    names = [case.split("@")[0] for case in args.cases or everything]
    cases = []
    for name in names:
        if name not in CASES:
            raise ValueError(f"Unknown case {name}")
        if NEEDS.get(name) not in (None, *names):
            raise ValueError(f"{name} needs {NEEDS[name]}")
        if name.startswith("wide") and not args.idle:
            raise ValueError(f"{name} needs --idle")
        if "load" in args.modes:
            clients = CASES[name] * args.scale
            cases.append({"name": name, "clients": clients, "direct": False})
        if "one" in args.modes and "hot" not in name:
            cases.append({"name": name + "-1", "clients": 1, "direct": True})
    # Writes first: the first block fills the values that reads need.
    cases.sort(key=lambda case: case["name"].removesuffix("-1") in NEEDS)
    fleets, result = [], {"run": run_id, "args": vars(args)}
    try:
        for index, spec in enumerate(args.fleets):
            name, _, options = spec.partition(":")
            binary = name.split("@")[0]
            bucket, port = f"duel-{run_id}-{index}", 8080 + 10 * index
            fleet = {"name": name, "bucket": bucket, "port": port}
            fleets.append(fleet)
            lab.s3(bucket, "PUT")
            settings = " ".join(options.split(",")) if options else ""
            start = f"bash duel.sh start {binary} {bucket} {port}"
            if binary.startswith("cello"):
                lab.guest("n1", f"bash duel.sh deploy {binary} {bucket}")

            def boot(node, start=start, settings=settings, bucket=bucket):
                ip = lab.state["ips"][node]
                line = f"env {settings} {start} {node} {ip} {args.transport}"
                lab.guest(node, f"nohup {line} >{bucket}.log 2>&1 </dev/null &")

            lab.each(boot)
        deadline = time.monotonic() + 120
        while True:
            time.sleep(1)
            try:
                before = {f["name"]: lab.members(f["bucket"]) for f in fleets}
                if all(map(ready, before.values())):
                    break
            except (sp.CalledProcessError, KeyError, TypeError, ValueError):
                pass
            if time.monotonic() > deadline:
                raise TimeoutError("A fleet did not open")
        lab.each(
            lambda n: lab.guest(
                n, "pgrep -x duel || (nohup ./duel agent :9100 >/dev/null 2>&1 </dev/null &)"
            )
        )
        for fleet in fleets:
            pids = lab.each(lambda n: lab.guest(n, f"cat {fleet['bucket']}.pid"))
            fleet["pids"] = [int(pids[n]) for n in SERVERS]
        plan = {
            "seed": args.seed,
            "blocks": args.blocks,
            "warm_ms": args.warm,
            "slice_ms": args.slice,
            "gap_ms": args.gap,
            "idle": args.idle,
            "fill": args.fill,
            "cases": cases,
            "fleets": [
                {
                    "name": f["name"],
                    "ips": [lab.state["ips"][n] for n in SERVERS],
                    "port": f["port"],
                    "pids": f["pids"],
                }
                for f in fleets
            ],
        }
        result["plan"], result["host"], rows = plan, [host_sample()], []
        started = time.monotonic()
        with ThreadPoolExecutor(1) as pool:
            job = pool.submit(lab.guest, "n4", "./duel", input=json.dumps(plan))
            while not job.done():
                time.sleep(2)
                result["host"].append(host_sample())
            rows = [json.loads(line) for line in job.result().splitlines()]
        result["seconds"] = time.monotonic() - started
        result["rows"], result["end"] = rows[:-1], rows[-1]
        after = {f["name"]: lab.members(f["bucket"]) for f in fleets}
        result["stable"] = after == before
        for fleet in fleets:
            bucket, port = fleet["bucket"], fleet["port"]
            fleet["state"] = lab.each(
                lambda n: json.loads(
                    lab.guest(n, f"bash duel.sh inspect cellule {bucket} {port}")
                )
            )
            fleet["errors"] = lab.each(
                lambda n: lab.guest(
                    n,
                    f"grep -Ei ' ERROR |panic|fenced|shortfall|degraded|evicted' {bucket}.log"
                    " | cut -c1-300 | tail -n 5 || true",
                )
            )
        result["fleets"] = fleets
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(result, default=str) + "\n")
    except BaseException:
        logs = lab.each(lambda n: lab.guest(n, "tail -n 40 duel-*.log | cut -c1-600"))
        for node, text in logs.items():
            print(node, text, sep="\n", file=sys.stderr)
        raise
    finally:
        buckets = " ".join(f["bucket"] for f in fleets)
        lab.each(lambda n: lab.guest(n, f"bash duel.sh stop cellule {buckets}"))
        for fleet in fleets:
            shutil.rmtree(lab.store() / fleet["bucket"], ignore_errors=True)
    return result


def quantile(bins, q):
    total, seen = sum(bins.values()), 0
    for step in sorted(bins, key=int):
        seen += bins[step]
        if seen >= q * total:
            return 1.02 ** int(step) / 1000
    return math.nan


def used(row, fleet, plan, *names):
    """Milliseconds or counts that one fleet used for a slice, put-off work included."""
    pids = next(f["pids"] for f in plan["fleets"] if f["name"] == fleet)
    return sum(
        after.get(f"{name}.{pid}", 0) - before.get(f"{name}.{pid}", 0)
        for before, after, pid in zip(row["before"], row["settled"], pids)
        for name in names
    )


def shared(row, name, end="settled"):
    pairs = zip(row["before"], row[end])
    return sum(after[name] - before[name] for before, after in pairs)


def interval(ratios):
    """The median ratio, and an exact interval that holds it 95% of the time.

    A busy host can stop a whole slice, for either fleet. The median counts such
    a slice, but one of them cannot move it far. Fewer than six blocks are too
    few for an interval, so the ends are then the lowest and the highest ratio.
    """
    ratios, n = sorted(ratios), len(ratios)
    skip, tail = 0, 0.5**n
    while tail <= 0.025:
        skip += 1
        tail += math.comb(n, skip) * 0.5**n
    skip = max(skip - 1, 0)
    return statistics.median(ratios), ratios[skip], ratios[n - 1 - skip]


def summarize(results, subject=None, reference=None):
    names = [f["name"] for f in results[0]["plan"]["fleets"]]
    reference = reference or next((n for n in names if n.startswith("cello")), names[-1])
    subject = subject or next(n for n in names if n != reference)
    groups = {}
    for number, result in enumerate(results):
        for row in result["rows"]:
            row["plan"] = result["plan"]
            blocks = groups.setdefault((row["case"], row["clients"]), {})
            blocks.setdefault((number, row["block"]), {})[row["fleet"]] = row
    table = []
    for (case, clients), blocks in groups.items():
        pairs = [
            (b[subject], b[reference])
            for b in blocks.values()
            if subject in b and reference in b
        ]
        # A slice without an answer is a stall. Leave out only a pair of them.
        pairs = [(a, b) for a, b in pairs if a["rps"] or b["rps"]]
        if not pairs:
            continue
        line = {"case": case, "clients": clients, "pairs": len(pairs)}
        line["speed"] = interval(
            [a["rps"] / b["rps"] if b["rps"] else math.inf for a, b in pairs]
        )
        for side, name in enumerate((subject, reference)):
            rows = [pair[side] for pair in pairs]
            bins = {}
            for row in rows:
                for step, count in row["bins"].items():
                    bins[step] = bins.get(step, 0) + count
            total = sum(row["total"] for row in rows)
            line[side] = {
                "fleet": name,
                "rps": sum(row["rps"] for row in rows) / len(rows),
                "p50": quantile(bins, 0.5),
                "p99": quantile(bins, 0.99),
                "cpu_us": 1000
                * sum(used(r, name, r["plan"], "user", "system") for r in rows)
                / total,
                "flushes": sum(shared(r, "disk_flushes") for r in rows) / total,
                "disk_kib": sum(shared(r, "disk_sectors") for r in rows) / 2 / total,
                "net_kib": sum(shared(r, "net_tx") for r in rows) / 1024 / total,
                "busy": 1
                - sum(shared(r, "cpu_" + k, "after") for r in rows for k in ("idle", "iowait"))
                / sum(
                    shared(r, "cpu_" + k, "after")
                    for r in rows
                    for k in ("user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal")
                ),
                "client_cores": sum(r["client_cores"] for r in rows) / len(rows),
            }
        line["latency"] = [line[0][k] / line[1][k] for k in ("p50", "p99")]
        line["cpu"] = line[0]["cpu_us"] / line[1]["cpu_us"]
        table.append(line)
    return subject, reference, table


def show(results, subject=None, reference=None):
    if len(results[0]["plan"]["fleets"]) < 2:
        print("One fleet: nothing to compare")
        return
    subject, reference, table = summarize(results, subject, reference)
    loads = [s["load1"] for r in results for s in r["host"]]
    print(
        f"{subject} against {reference}: {len(results)} runs, "
        f"host load {min(loads):.0f} to {max(loads):.0f}, "
        f"stable={all(r['stable'] for r in results)}"
    )
    print(
        f"{'case':14} {'n':>3} {'throughput [95%]':>22} {'rps':>15} {'p50 ms':>13} "
        f"{'p99 ms':>13} {'CPU us/op':>12} {'flush/op':>10} {'KiB disk':>10} {'busy':>9} {'client':>6}"
    )
    for line in table:
        a, b = line[0], line[1]
        mid, low, high = line["speed"]
        print(
            f"{line['case']:14} {line['pairs']:3} {mid:7.2f} [{low:4.2f}, {high:4.2f}] "
            f"{a['rps']:7.0f} {b['rps']:7.0f} {a['p50']:6.2f} {b['p50']:6.2f} "
            f"{a['p99']:6.1f} {b['p99']:6.1f} {a['cpu_us']:6.0f} {b['cpu_us']:5.0f} "
            f"{a['flushes']:5.2f} {b['flushes']:4.2f} {a['disk_kib']:5.1f} {b['disk_kib']:4.1f} "
            f"{a['busy']:4.0%} {b['busy']:4.0%} {max(a['client_cores'], b['client_cores']):6.2f}"
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["up", "push", "run", "report", "down"])
    parser.add_argument("lab", help="lab directory, or the first result to report")
    parser.add_argument("rest", nargs="*", help="NAME=BINARY to push, or more results")
    parser.add_argument("--archives", type=Path)
    parser.add_argument("--store", type=Path, help="directory for the store's data")
    parser.add_argument("--out", type=Path)
    parser.add_argument(
        "--fleets",
        type=lambda text: text.split("/"),
        default=["candidate", "cello"],
        help="NAME[:SETTING=VALUE,...] separated by /",
    )
    parser.add_argument("--cases", type=lambda text: text.split(","))
    parser.add_argument("--modes", type=lambda text: text.split(","), default=["load", "one"])
    parser.add_argument(
        "--scale", type=int, default=1, help="multiply the clients of the load mode"
    )
    parser.add_argument("--transport", choices=["default", "http", "stream"], default="default")
    parser.add_argument("--blocks", type=int, default=6)
    parser.add_argument("--slice", type=int, default=1200)
    parser.add_argument("--warm", type=int, default=200)
    parser.add_argument("--gap", type=int, default=150)
    parser.add_argument("--idle", type=int, default=0)
    parser.add_argument("--fill", type=int, default=0)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--subject")
    parser.add_argument("--reference")
    args = parser.parse_args()
    if args.action == "report":
        paths = [Path(args.lab), *map(Path, args.rest)]
        show([json.loads(p.read_text()) for p in paths], args.subject, args.reference)
        return
    lab = Lab(args.lab)
    if args.action == "up":
        lab.up(args.archives, args.store)
    elif args.action == "push":
        lab.push(dict(item.split("=", 1) for item in args.rest))
    elif args.action == "down":
        lab.down()
    else:
        result = run(lab, args)
        show([result], args.subject, args.reference)
        for fleet in result["fleets"]:
            for node, text in fleet["errors"].items():
                if text:
                    print(fleet["name"], node, text, file=sys.stderr)


if __name__ == "__main__":
    main()
