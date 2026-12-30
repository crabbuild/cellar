# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Run a complete, paired fleet comparison in a private Lima home."""

import argparse
import json
import os
import platform
import subprocess as sp
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from analyze import SERVERS, checksum, ready, report, schedule, validate
from lab import ROOT, command, laboratory


def processes():
    result = {}
    for row in command("ps", "-Axo", "pid=,time=").splitlines():
        pid, duration = row.split()
        seconds = 0
        for part in duration.split(":"):
            seconds = seconds * 60 + float(part)
        result[int(pid)] = seconds
    return time.monotonic(), result


def swapouts():
    return int(command("vm_stat").split("Swapouts:")[1].split()[0].rstrip("."))


def monitor(lab, bucket, job, samples):
    start, before = processes()
    initial_swap = swapouts()
    while not job.done() or not samples:
        members = lab.members(bucket)
        io = command("iostat", "-w", "1", "-c", "2", "disk0").splitlines()[-1].split()
        now, current = processes()
        if not lab.pids <= current.keys():
            raise RuntimeError("Lost a benchmark process")
        other = sum(
            max(0, v - before.get(pid, 0))
            for pid, v in current.items()
            if pid not in lab.pids
        )
        samples.append(
            {
                "time": time.time(),
                "members": members,
                "load1": os.getloadavg()[0],
                "interval": now - start,
                "other_cores": other / (now - start),
                "busy": 100 - float(io[5]),
                "disk_mbps": float(io[2]),
                "swapout_mib": (swapouts() - initial_swap)
                * os.sysconf("SC_PAGE_SIZE")
                / 2**20,
            }
        )
        start, before = now, current


def health_signals(lab, node, bucket):
    # Retain categories for failed trials without collecting raw node logs.
    return json.loads(lab.guest(
        node, f"python3 - {bucket}.log", stderr=sp.PIPE,
        input="""import collections, json, sys
tags = ("gray follower", "correlated member stall", "member append failed",
        "activation transition not applied", "panic", "fenced", "shortfall",
        "degraded", " error ")
counts = collections.Counter()
with open(sys.argv[1], errors="replace") as log:
    for line in log:
        text = line.lower()
        for tag in tags:
            if tag in text:
                counts[tag.strip()] += 1
                break
print(json.dumps(counts))
""",
    ))


def audit(lab, node, bucket, pipeline, transport, paired_depth=None):
    state = json.loads(lab.guest(node, f"bash node.sh inspect {bucket}"))
    data = lab.guest(node, f"du -sk {bucket}/peerlog/*")
    replicas = {
        Path(path).name: int(size)
        for size, path in (line.split() for line in data.splitlines())
    }
    errors = lab.guest(
        node,
        f"grep -Eic ' ERROR |panic|fenced|shortfall|degraded' {bucket}.log || test $? = 1",
    )
    durability = state.get("durability") or {}
    launch = None
    if paired_depth is not None:
        launch = lab.guest(node, f"cat {bucket}.pipeline")
        if launch != f"stream {paired_depth}":
            raise ValueError("incorrect paired stream launch")
    depth = selected = None
    if pipeline is not None or transport is not None:
        # Verify what the guest actually selected, including old binaries
        # which silently ignore the benchmark setting.
        observed = lab.guest(
            node,
            f"python3 - {bucket}.log",
            input="""import json, sys
for line in open(sys.argv[1]):
    try:
        item = json.loads(line)
    except ValueError:
        continue
    if isinstance(item, dict) and item.get("event") == "embedded_node_started":
        print(json.dumps([item.get("log_pipeline"), item.get("log_transport")]))
""",
        )
        depth, selected = json.loads(observed)
        if pipeline is not None and depth != pipeline:
            raise ValueError("candidate pipeline was not applied")
        if transport is not None and selected != transport:
            raise ValueError("requested transport was not applied")
        if transport == "http" and pipeline is None and depth not in (None, 4):
            raise ValueError("matched HTTP requires default pipeline depth four")
        if paired_depth is not None and depth != paired_depth:
            raise ValueError("native stream depth differs from launch")
        if transport == "stream" and paired_depth is None and depth not in (None, 4):
            raise ValueError("matched streams require pipeline depth four")
    return {
        "paired_launch": launch,
        "pipeline": pipeline,
        "observed_pipeline": depth,
        "transport": selected,
        "replication_latency": durability.get("replication_latency"),
        "decisions": durability.get("decisions"),
        "owned": state["owned_cells"],
        "pressured": state["node_load"]["pressured"],
        "replica_kib": replicas,
        "errors": int(errors),
        "health_signals": health_signals(lab, node, bucket) if int(errors) else {},
    }


def load_trial(lab, bucket, cmd, args):
    if args.suite != "services":
        return lab.guest("n4", cmd), {}
    if args.primitive not in ("sql", "kv", "fs"):
        return lab.guest("n4", cmd, stderr=sp.PIPE), {}
    cmd += f" {args.cells}"
    # Stop generating traffic before sampling each owner. Both engines pay
    # the same untimed pause and warm up fresh connections for the read phase.
    writes = lab.guest("n4", cmd + " write", stderr=sp.PIPE).splitlines()
    versions = json.loads(writes.pop())
    decisions = {}
    for node in SERVERS:
        state = json.loads(lab.guest(node, f"bash node.sh inspect {bucket}"))
        decisions[node] = (state.get("durability") or {}).get("decisions")
    reads = lab.guest("n4", cmd + " read", input=json.dumps(versions), stderr=sp.PIPE)
    return "\n".join([*writes, reads]), {"write_versions": versions, "write_decisions": decisions}


def trial(lab, spec, args, *, samples=None):
    if samples is None:
        samples = []
    bucket = f"fleet-{args.primitive}-{spec['id']}"
    engine = spec["engine"]
    pipeline = args.candidate_pipeline if engine == "candidate" else None
    paired_depth = getattr(args, "paired_depth", None)
    if paired_depth is not None and (
        args.suite != "services" or args.transport != "stream" or spec["mode"] != "stream"
        or args.candidate_pipeline is not None or paired_depth not in (1, 2, 4, 8)
    ):
        raise ValueError("paired depth requires a shared service stream configuration")
    transport = args.transport if engine != "cello" and args.transport != "default" else None
    lab.s3(bucket, "PUT")
    if engine == "cello":
        lab.guest("n1", f"bash node.sh deploy {bucket}")

    def start(node):
        script = f"bash node.sh {engine} {bucket} {node} {lab.ips[node]} {spec['mode']}"
        if paired_depth is not None:
            script += f" {paired_depth}"
        if args.suite == "services":
            script = f"env CELLULE_PERF_SERVICES=true {script}"
        if pipeline is not None:
            script = f"env CELLULE_PERF_LOG_PIPELINE={pipeline} {script}"
        lab.guest(node, f"nohup {script} >{bucket}.log 2>&1 </dev/null &")

    with ThreadPoolExecutor(3) as pool:
        list(pool.map(start, SERVERS))
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            time.sleep(1)
            try:
                initial = lab.members(bucket)
                if ready(initial):
                    break
            except (sp.CalledProcessError, KeyError, TypeError):
                continue
        else:
            raise TimeoutError(f"Fleet did not open for {bucket}")
        ips = " ".join(lab.ips[n] for n in SERVERS)
        cmd = f"./load {args.seconds} {spec['rotation']} {args.suite} {args.primitive} {ips}"
        if args.suite == "services":
            cmd += f" {args.clients} {args.width} {args.jobs}"
        job = pool.submit(load_trial, lab, bucket, cmd, args)
        monitor(lab, bucket, job, samples)
        output, evidence = job.result()
        rows = [json.loads(line) for line in output.splitlines()]
        end = lab.members(bucket)
        nodes = {n: audit(lab, n, bucket, pipeline, transport, paired_depth) for n in SERVERS}
        for node in SERVERS:
            lab.guest(node, f"bash node.sh stop {bucket}")
        return {
            "spec": spec,
            "initial": initial,
            "samples": samples,
            "end": end,
            "nodes": nodes,
            "rows": rows,
            **evidence,
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path)
    for name in ("candidate", "out"):
        parser.add_argument("--" + name, required=True, type=Path)
    parser.add_argument("--archives", type=Path)
    parser.add_argument("--seconds", type=int, default=6)
    parser.add_argument("--candidate-pipeline", type=int, choices=(2, 4, 8))
    parser.add_argument("--cycles", type=int, default=1)
    parser.add_argument("--suite", choices=["full", "serial"], default="full")
    parser.add_argument("--primitive", choices=["kv", "sql"], default="kv")
    parser.add_argument(
        "--transport", choices=["default", "http", "stream"], help="only run this peer transport"
    )
    args = parser.parse_args()
    if args.transport != "default" and args.baseline is None:
        parser.error("supply --baseline for three-way comparisons")
    if args.transport == "default" and args.candidate_pipeline is not None:
        parser.error("default transport comparison requires the default pipeline")
    if args.transport == "stream" and args.candidate_pipeline not in (None, 4):
        parser.error("matched streams require pipeline depth four")
    if not 1 <= args.seconds <= 300 or args.cycles < 1:
        parser.error("Use 1–300 seconds and at least one cycle")
    args.out.mkdir(parents=True)
    meta = {
        "seconds": args.seconds,
        "cycles": args.cycles,
        "candidate_pipeline": args.candidate_pipeline,
        "suite": args.suite,
        "primitive": args.primitive,
        "transport": args.transport,
        "plan": schedule(args.cycles, args.suite, args.transport),
        "host": platform.platform(),
        "cpus": os.cpu_count(),
        "python": platform.python_version(),
        "cpu": command("sysctl", "-n", "machdep.cpu.brand_string"),
        "memory": command("sysctl", "-n", "hw.memsize"),
        "sources": {
            str(p.relative_to(ROOT)): checksum(p)
            for p in sorted(ROOT.rglob("*"))
            if p.is_file()
            and p.suffix in {".go", ".js", ".json", ".py", ".yaml", ".sh"}
        },
        "versions": {
            tool: command(tool, opt).splitlines()[0]
            for tool, opt in [
                ("go", "version"),
                ("limactl", "--version"),
                ("rustfs", "--version"),
            ]
        },
    }
    with laboratory(args, meta) as lab:
        (args.out / "manifest.json").write_text(json.dumps(meta, indent=2) + "\n")
        files = {"manifest.json": checksum(args.out / "manifest.json")}
        for spec in meta["plan"]:
            print(time.ctime(), spec, flush=True)
            result = trial(lab, spec, args)
            path = args.out / (spec["id"] + ".json")
            path.write_text(json.dumps(result, indent=2) + "\n")
            validate(result, spec, meta)
            files[path.name] = checksum(path)
        (args.out / "checksums.json").write_text(json.dumps(files, indent=2) + "\n")
    report(args.out)


if __name__ == "__main__":
    main()
