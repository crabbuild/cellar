#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Native SQLite fleet workload. Local runs are diagnostic, even on Linux."""

import argparse
import collections
import concurrent.futures
import hashlib
import http.client
import json
import math
from pathlib import Path
import platform
import threading
import time

from fleet_witness import Lab, require, save, wait
from run import request
from linux_node import storage_probe

NODES = ("node1", "node2", "node3")


def sql(conn, cell, op):
    conn.request("GET" if op == "read" else "POST", "/cells/" + cell, headers={"X-Cellar-SQL": op})
    response = conn.getresponse()
    body = response.read()
    require(response.status == 200, f"{op} returned HTTP {response.status}")
    row = json.loads(body)
    require(row["node"] in NODES and type(row["writes"]) is int, "invalid SQL reply")
    return row["node"], row["writes"]


def once(lab, node, cell, op):
    conn = http.client.HTTPConnection(lab.ports[node][0], timeout=35)
    try:
        return sql(conn, cell, op)
    finally:
        conn.close()


def sample(lab):
    result = {}
    for node in NODES:
        state = json.loads(request("http://" + lab.ports[node][1] + "/state"))
        result[node] = {key: state[key] for key in ("durability", "output_proofs")}
    return result


def ready(samples, ttl):
    for state in samples.values():
        d = state["durability"]
        owner = d["owner"] or {}
        if not (d["authoritative"] and d["lease_ttl_ms"] == ttl and owner.get("mode") == "fleet"
                and owner["eligible"] == owner["installed"] == owner["target"] == 2):
            return False
    return True


def audit(before, after, expected, ttl):
    require(ready(before, ttl) and ready(after, ttl), "lease or witness coverage mismatch")
    total = collections.Counter()
    for node in NODES:
        a, b = before[node]["durability"], after[node]["durability"]
        require(a["generation"] == b["generation"] and a["sampled_ms"] <= b["sampled_ms"]
                and a["owner"]["epoch"] == b["owner"]["epoch"]
                and a["owner"]["assignment_changes"] == b["owner"]["assignment_changes"],
                "owner or witness assignment changed")
        proof = {k: after[node]["output_proofs"][k] - before[node]["output_proofs"][k]
                 for k in ("started", "errors", "fleet", "bucket")}
        require(proof["started"] == expected[node] and proof["errors"] == 0, "unexpected adapter activity")
        for source in ("fleet", "bucket", "unknown"):
            old, new = (x["decisions"]["default"][source] for x in (a, b))
            outputs = new["released_outputs"] - old["released_outputs"]
            require(outputs == proof.get(source, 0) >= 0 and old["refused_outputs"] == new["refused_outputs"]
                    and old["rejected"] == new["rejected"], "inconsistent output decisions")
            total[source] += outputs
        require(proof["fleet"] + proof["bucket"] == expected[node], "missing proof")
    return dict(total)


def check_rows(rows, owners, n):
    seen = collections.defaultdict(list)
    last = collections.Counter()
    for client, cell, node, value, latency in rows:
        require(node == owners[cell] and latency > 0 and value > last[client, cell], "unexpected owner or ordering")
        seen[cell].append(value)
        last[client, cell] = value
    require(len(rows) == n and seen.keys() == owners.keys(), "incomplete workload")
    for values in seen.values():
        require(sorted(values) == list(range(1, len(values) + 1)), "counter gap or duplicate")
    return {cell: len(values) for cell, values in seen.items()}


def workload(lab, out, case, clients, n, ttl):
    if case == "single":
        clients = 1
    sharded = case in ("independent", "forwarded")
    if sharded:
        clients -= clients % 3
    cells = [f"{case}-{i}" for i in range(clients if sharded else 1)]
    owners = {}
    for i, cell in enumerate(cells):
        node, value = once(lab, NODES[i % 3], cell, "init")
        require(value == 0, "reused cell")
        owners[cell] = node
    if sharded:
        require(set(owners.values()) == set(NODES), "workload missing owners")
    def probe():
        return {"local": storage_probe(lab.root)} if isinstance(lab, Lab) else lab.probe()

    disk_before = probe()
    save(out / "disk-before.json", disk_before)
    start = threading.Barrier(clients + 1, timeout=45)

    def worker(i):
        cell = cells[i % len(cells)]
        node = owners[cell]
        ingress = NODES[(NODES.index(node) + 1) % 3] if case in ("forwarded", "hot-forwarded") else node
        conn = http.client.HTTPConnection(lab.ports[ingress][0], timeout=35)
        rows = []
        try:
            require(sql(conn, cell, "read") == (node, 0), "bad preflight")
            start.wait()
            for _ in range(i, n, clients):
                t = time.perf_counter_ns()
                actual, value = sql(conn, cell, "write")
                end = time.perf_counter_ns()
                rows.append((i, cell, actual, value, end - t))
            return end, rows
        except Exception:
            start.abort()
            raise
        finally:
            conn.close()

    with concurrent.futures.ThreadPoolExecutor(max_workers=clients) as pool:
        jobs = [pool.submit(worker, i) for i in range(clients)]
        try:
            wait("primed clients", lambda: start.n_waiting == clients or start.broken)
            before = sample(lab)
            save(out / "before.json", before)
            t0 = time.perf_counter_ns()
            start.wait()
        except Exception:
            start.abort()
            raise
        results = [job.result() for job in jobs]
    duration = (max(end for end, _ in results) - t0) / 1e9
    rows = [row for _, batch in results for row in batch]
    after = sample(lab)
    disk_after = probe()
    save(out / "disk-after.json", disk_after)
    save(out / "responses.json", rows)
    save(out / "after.json", after)
    counts = check_rows(rows, owners, n)
    for cell, count in counts.items():
        require(once(lab, owners[cell], cell, "read") == (owners[cell], count), "wrong final value")
    proofs = audit(before, after, collections.Counter(row[2] for row in rows), ttl)
    latency = sorted(row[-1] / 1e6 for row in rows)
    report = dict(case=case, clients=clients, requests=n, seconds=duration, requests_s=n / duration,
                  p50_ms=latency[math.ceil(n * .50) - 1], p99_ms=latency[math.ceil(n * .99) - 1],
                  stable=all(sample["stable"] for d in (disk_before, disk_after) for sample in d.values()),
                  proofs=proofs, fleet_only=proofs["fleet"] == n)
    save(out / "result.json", report)
    print(json.dumps(report), flush=True)
    return owners, counts


def recover(lab, owners, counts):
    cell = next(c for c in owners if owners[c] == "node1")
    start = time.perf_counter()
    lab.kill("node1")
    failures = []

    def probe():
        try:
            node, value = once(lab, "node2", cell, "read")
        except (OSError, RuntimeError, http.client.HTTPException) as error:
            failures.append(type(error).__name__)
            return False
        require(node != "node1" and value == counts[cell], "lost acknowledged writes")
        return node

    node = wait("post-kill read", probe, 90)
    elapsed = time.perf_counter() - start
    require(once(lab, node, cell, "write") == (node, counts[cell] + 1), "post-kill write failed")
    require(once(lab, node, cell, "read") == (node, counts[cell] + 1), "post-kill readback failed")
    return dict(kill_to_read_s=elapsed, kill_to_write_verified_s=time.perf_counter() - start,
                failed_read_probes=failures, recovered_writes=counts[cell])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--local", type=Path, metavar="BINARY")
    mode.add_argument("--linux", type=Path, metavar="INVENTORY")
    parser.add_argument("--ttl-ms", type=int, required=True)
    parser.add_argument("--clients", type=int, default=16)
    parser.add_argument("--requests", type=int, default=1600, help="per case")
    args = parser.parse_args()
    root = args.root.resolve()
    require(3 <= args.clients <= min(256, args.requests) and args.ttl_ms > 0, "invalid workload")
    root.mkdir(mode=0o700)
    if args.local:
        binary = args.local.resolve()
        with binary.open("rb") as stream:
            hosts = dict(local=platform.platform(), binary=hashlib.file_digest(stream, "sha256").hexdigest())
        lab = Lab(root / "local", binary, "fleet", "stream")
    else:
        from linux_hosts import LinuxLab
        lab = LinuxLab(args.linux)
    try:
        lab.start()
        if not args.local:
            hosts = lab.hosts
        save(root / "environment.json", dict(hosts=hosts, ttl_ms=args.ttl_ms, diagnostic=bool(args.local),
                                             client=platform.platform(), transport="stream", threads=2))
        for node in NODES:
            lab.launch(node, ttl_ms=args.ttl_ms)
        for node in NODES:
            lab.ready(node)
        wait("full witness sets", lambda: ready(sample(lab), args.ttl_ms), 90)
        for case in ("single", "hot", "hot-forwarded", "independent", "forwarded"):
            out = root / case
            out.mkdir()
            owners, counts = workload(lab, out, case, args.clients, args.requests, args.ttl_ms)
        recovery = recover(lab, owners, counts)
        save(root / "recovery.json", recovery)
        print(json.dumps(recovery))
    finally:
        lab.close()


if __name__ == "__main__":
    main()
