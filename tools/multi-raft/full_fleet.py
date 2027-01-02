# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Run the all-paths RF3 benchmark against a disposable local RustFS.

Build the optimized library test binary using the discovery-scale workflow
profile and cargo test --locked -p cellule --lib --no-run. Pass its executable
as --binary. Use a new --output directory outside the repository for each run.
HTTP counts include background requests, misses and conditional failures.
Reconcile retained versions with acknowledged PUTs and their payload bytes.
Reject unresolved writes. A clean CAS rejection costs a request and stores no version.
Each serial admission ends at its first verified application response. At
--rate 1000, 100 callers send hot bursts of 20 or evenly spaced uniform calls.
Use --storage-processes 4 for one child per storage host on the local kernel.
Use --idle-reads-under 100 and --assignment-reads-per-thousand-under 50 to
enforce fleet and application budgets independently after all windows.
"""

import argparse
import collections
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import tempfile
import time

import discovery_scale
import store_probe
import trial_clock

TEST = "raft::discovery::quorum_tests::rustfs_all_paths_thousand"
WINDOW = "verified fleet S3 "
CLOSED = "service traffic through shutdown "
JOINS = "verified fleet join-to-echo ms "


def registration(output):
    """Time each serial admission through its first authenticated application response."""
    timings = [json.loads(line[len(JOINS):]) for line in output.splitlines() if line.startswith(JOINS)]
    launches = re.findall(r"^registered 996 live services, 0 prepublished, launch (\d+) ms$", output, re.M)
    if len(timings) != 1 or len(launches) != 1:
        raise ValueError("Missing or duplicate cold registration evidence")
    samples = timings[0]
    launch = int(launches[0])
    if (not isinstance(samples, list) or len(samples) != 996
            or any(type(ms) is not int or ms <= 0 for ms in samples) or sum(samples) > launch):
        raise ValueError("Invalid serial join-to-echo observations")
    p99 = sorted(samples)[(len(samples) * 99 - 1) // 100]
    if p99 >= 5000:
        raise ValueError(f"Join-to-echo p99 {p99} ms exceeds the <5 s target")
    return dict(services=len(samples), launch_ms=launch, p99_ms=p99, max_ms=max(samples))


def rates(sample, rate, production_archive=False):
    duration = sample["elapsed_ms"] / 1000
    if duration <= 0:
        raise ValueError("Missing observation interval")
    http = sample["http"]
    totals = collections.Counter()
    for counts in http["attempts"].values():
        if any(type(value) is not int or value < 1 for value in counts.values()):
            raise ValueError("Invalid request counters")
        totals.update(counts)
    if (set(totals) - {"GET", "HEAD", "LIST", "PUT", "POST", "DELETE"} or http["pending"]
            or sum(totals.values()) != sum(http["statuses"].values()) + http["cancelled"]
            or any(not 200 <= int(status) < 500 or int(status) in (401, 403) for status in http["statuses"])):
        raise ValueError("Unaccounted or failed HTTP requests")
    detail = http.get("read_detail")
    families = {"archive", "group_directory"}
    if not isinstance(detail, dict) or set(detail) - families:
        raise ValueError("Missing or invalid read breakdown")
    for family in families:
        counts = http["attempts"].get(family, {})
        observed = detail.get(family, {})
        if (not isinstance(observed, dict) or any(type(n) is not int or n < 1 for n in observed.values())
                or sum(observed.values()) != sum(counts.get(method, 0) for method in ("GET", "HEAD", "LIST"))):
            raise ValueError("Inconsistent read breakdown")
    work = sample["workload"]
    interval = 10_000 if production_archive else 100
    if work.get("archive_interval_ms") != interval:
        raise ValueError("Unexpected archive interval")
    if sample["window"] == "repair":
        if work != {"groups": 2, "receipts": 4, "archive_interval_ms": interval}:
            raise ValueError("Incomplete repair")
    else:
        active = sample["window"] != "idle"
        if (duration < 30 or sample["leases_renewed"] != 4 or work["managed_trust_reads"] <= 0
                or work["assignments"] != (rate * 30 if active else 0)
                or work["quorum_writes"] != (60 if active else 0)
                or http["attempts"].get("heartbeat", {}).get("PUT", 0) < 1
                or http["attempts"].get("lease", {}).get("PUT", 0) < 4
                or http["attempts"].get("fleet_head", {}).get("GET", 0) < 1):
            raise ValueError("Incomplete lease, trust, heartbeat or application evidence")
    reads = sum(totals[k] for k in ("GET", "HEAD", "LIST"))
    writes = sum(totals[k] for k in ("PUT", "POST", "DELETE"))
    if sample["window"] != "repair":
        phases = work.get("assignment_phase_reads")
        observed = work.get("assignment_reads")
        gates = http["attempts"].get("service_grant", {}).get("GET", 0)
        if (not isinstance(phases, dict) or set(phases) != {"resolve", "confirm", "admit"}
                or any(type(v) is not int or v < 0 for v in phases.values())
                or type(observed) is not int or observed != sum(phases.values())
                or not gates <= observed <= reads or bool(gates) != active or bool(observed) != active):
            raise ValueError("Incomplete or inconsistent assignment read evidence")
        if active:
            burst = max(1, rate // 50) if sample["window"] == "hot" else 1
            if (any(type(work.get(key)) is not int for key in ("target_per_sec", "callers", "burst", "p99_ms"))
                    or work["target_per_sec"] != rate or work["callers"] != min(rate, 100)
                    or work["burst"] != burst or not 0 < work["p99_ms"] < 250
                    or sample["elapsed_ms"] > 30_250):
                raise ValueError(f"Incomplete assignment schedule or latency in {sample['window']}")
            sample["reads_per_assignment"] = observed / work["assignments"]
    return dict(sample, totals=dict(totals), per_second={
        key: value / duration for key, value in dict(totals, reads=reads, writes=writes).items()
    })


PIDS = "verified storage PIDs "


def verify_storage(output, rows, storage_processes):
    process_sets = [json.loads(s[len(PIDS):]) for s in output.splitlines() if s.startswith(PIDS)]
    if not storage_processes:
        if process_sets or any(r.get("storage") or r.get("coordinator_http") for r in rows):
            raise ValueError("Unexpected independent processes")
        return
    if len(process_sets) != 1 or storage_processes != 4:
        raise ValueError("Missing or duplicate storage process evidence")
    owners = process_sets[0]
    identities = [owners["coordinator"], *owners["storage"]]
    if (len(identities) != 5 or any(type(pid) is not int or pid < 1 for pid in identities)
            or len(set(identities)) != 5):
        raise ValueError("Expected a coordinator and four distinct storage processes")
    for row in rows:
        workers = row.get("storage", [])
        if len(workers) != 4 or {w["pid"] for w in workers} != set(owners["storage"]):
            raise ValueError("Missing or duplicate storage worker")
        if row["window"] != "repair":
            for w in workers:
                methods = w["http"]["attempts"]
                if (w["leases"] != 1 or type(w["trust_reads"]) is not int or w["trust_reads"] < 1
                        or any(methods.get(family, {}).get(verb, 0) < 1 for family, verb in (
                            ("lease", "PUT"), ("fleet_head", "GET"), ("node_directory", "GET")))):
                    raise ValueError("Worker missing lease, managed trust or node directory traffic")
            if row["workload"]["managed_trust_reads"] != sum(w["trust_reads"] for w in workers):
                raise ValueError("Managed trust counters disagree")
        combined = collections.Counter()
        for part in [row["coordinator_http"], *(w["http"] for w in workers)]:
            counts = http_counts(part)
            if (part["pending"] or sum(sum(v.values()) for v in part["attempts"].values())
                    != sum(part["statuses"].values()) + part["cancelled"]):
                raise ValueError("Unaccounted process HTTP traffic")
            combined.update(counts)
        if combined != http_counts(row["http"]):
            raise ValueError("Process traffic does not reconcile with the fleet")
    return owners


def http_counts(http):
    counters = {}
    for kind in ("attempts", "read_detail"):
        for family, verbs in http[kind].items():
            for verb, count in verbs.items():
                counters[(kind, family, verb)] = count
    for status, count in http["statuses"].items():
        counters[("status", status)] = count
    counters["cancelled"] = http["cancelled"]
    if any(type(n) is not int or n < 0 for n in counters.values()):
        raise ValueError("Invalid process counters")
    return collections.Counter(counters)


def verify(output, rate, production_archive=False, storage_processes=0):
    rows = [rates(json.loads(s[len(WINDOW):]), rate, production_archive)
            for s in output.splitlines() if s.startswith(WINDOW)]
    if [r["window"] for r in rows] != ["idle", "hot", "uniform", "repair"]:
        raise ValueError("Missing, duplicate or misplaced S3 window")
    verify_storage(output, rows, storage_processes)
    for proof in ("verified 996 service-only publications outside the managed roster",
                  "verified automatic heartbeat takeover shards=32 epoch=2",
                  "verified automatic heartbeat takeover shards=32 epoch=3",
                  "verified two repaired RF3 groups, four cell receipts and terminal removal",
                  r"verified 996 current service heartbeats after repair, minimum sequence (?:[2-9]|[1-9]\d+)",
                  r"verified 996 withdrawals in \d+ ms, 0 services retained"):
        if sum(bool(re.fullmatch(proof, s)) for s in output.splitlines()) != 1:
            raise ValueError("Missing or repeated proof: " + proof)
    return rows


def verify_heartbeat_inventory(history, attempts):
    # The shutdown snapshot follows all publisher and writer tasks. Require
    # every attempt to be either acknowledged or a definitive CAS rejection.
    # A lost response, cancellation or in-flight PUT cannot explain a gap.
    keys = ("puts", "conditional_puts", "confirmed_puts", "conflicts",
            "attempted_write_bytes", "confirmed_write_bytes")
    if any(type(attempts.get(k)) is not int or attempts[k] < 0 for k in keys):
        raise ValueError("Missing or invalid heartbeat PUT accounting")
    rejected = attempts["conflicts"]
    excluded = attempts["attempted_write_bytes"] - attempts["confirmed_write_bytes"]
    if (attempts["puts"] != attempts["conditional_puts"]
            or attempts["confirmed_puts"] + rejected != attempts["puts"]
            or not rejected <= excluded <= rejected * 64 * 1024):
        raise ValueError("Unresolved heartbeat PUTs or payload bytes")
    if (history["objects"] != 32 or history["min_versions"] < 2
            or history["versions"] != attempts["confirmed_puts"]
            or history["current_bytes"] + history["historical_bytes"] != attempts["confirmed_write_bytes"]):
        raise ValueError("Provider heartbeat versions differ from acknowledged writes")
    return {k: attempts[k] for k in keys}


def check_assignment_budget(rows, limit):
    for row in rows:
        if row["window"] in ("hot", "uniform"):
            work = row["workload"]
            if work["assignment_reads"] * 1000 >= limit * work["assignments"]:
                raise ValueError(f"{row['window']} exceeded the assignment read budget of <{limit}/1000")


def check_idle_budget(idle, limit):
    # Compare exact totals. Rounding a rate at the threshold changes the result.
    reads = sum(idle["totals"].get(k, 0) for k in ("GET", "HEAD", "LIST"))
    if reads * 1000 >= limit * idle["elapsed_ms"]:
        raise ValueError(f"Expected idle reads/s below {limit}, saw {reads} reads in {idle['elapsed_ms']} ms")


def address():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return "127.0.0.1:" + str(sock.getsockname()[1])


def run(binary, out, rate, work, version_all=False, production_archive=False, storage_processes=0):
    addr = address()
    endpoint = "http://" + addr
    bucket = "cellule-all-paths-" + secrets.token_hex(8)
    history_bucket = bucket if version_all else bucket + "-history"
    access, secret = secrets.token_hex(10), secrets.token_hex(24)
    prefix = "trial-" + secrets.token_hex(8)
    env = {k: v for k, v in os.environ.items() if not k.startswith((
        "AWS_", "RUSTFS_", "CELLULE_", "OTEL_", "RUST_LOG", "RUST_BACKTRACE"))}
    env.update(TMPDIR=str(work), NO_PROXY="127.0.0.1,localhost", no_proxy="127.0.0.1,localhost")
    store = work / "store"
    store.mkdir()
    server = subprocess.Popen(
        ["rustfs", "server", "--address", addr, "--console-address", address(), str(store)],
        cwd=work, env=dict(env, HOME=str(work), RUSTFS_ACCESS_KEY=access,
                           RUSTFS_SECRET_KEY=secret, RUSTFS_CONSOLE_ENABLE="false"),
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        store_probe.wait_store_ready(endpoint)
        if server.poll() is not None:
            raise RuntimeError("Private RustFS exited early")
        checks = {"primary": store_probe.probe(endpoint, bucket, access, secret, versioned=version_all)}
        if not version_all:
            checks["heartbeat"] = store_probe.probe(endpoint, history_bucket, access, secret, versioned=True)
        print("Private RustFS passed CAS and version checks", flush=True)
        env.update(AWS_ACCESS_KEY_ID=access, AWS_SECRET_ACCESS_KEY=secret,
                   AWS_EC2_METADATA_DISABLED="true", CELLULE_CELL_GROUPS_RUSTFS_ENDPOINT=endpoint,
                   CELLULE_CELL_GROUPS_RUSTFS_BUCKET=bucket, CELLULE_CELL_GROUPS_RUSTFS_PREFIX=prefix,
                   CELLULE_BENCH_VERSIONED_BUCKET=history_bucket,
                   CELLULE_BENCH_PRODUCTION_ARCHIVE=str(production_archive).lower(),
                   CELLULE_BENCH_ASSIGNMENTS_PER_SEC=str(rate))
        if storage_processes:
            env["CELLULE_BENCH_STORAGE_PROCESSES"] = str(storage_processes)
        start = time.monotonic()
        with trial_clock.observe() as clock, (work / "events").open("w+") as events:
            result = subprocess.run(
                [binary, "--exact", "--test-threads=1", "--format=pretty", "--color=never",
                 "--ignored", "--nocapture", TEST], env=env, stderr=events, stdout=subprocess.PIPE,
                text=True, timeout=7200)
            events.seek(0)
            trace = events.read()
        elapsed = time.monotonic() - start
        for sensitive in (access, secret, endpoint, history_bucket, bucket, prefix):
            trace = trace.replace(sensitive, "[redacted]")
            result.stdout = result.stdout.replace(sensitive, "[redacted]")
        (out / "events.log").write_text(trace + "\n" + result.stdout)
        (out / "clock.json").write_text(json.dumps(clock) + "\n")
        print("Libtest exit", result.returncode, "in", round(elapsed, 2), "seconds", flush=True)
        result.check_returncode()
        discovery_scale.verify(result.stdout, [TEST])
        joins = registration(trace)
        trial_clock.verify(clock)
        if server.poll() is not None:
            raise RuntimeError("Private store lost during trial")
        rows = verify(trace, rate, production_archive, storage_processes)
        # The independent version inventory is outside all timed windows.
        base = prefix + "/full-fleet/materialized/tenant/hosts/raft/" + "01" * 16 + "/fleet/"
        history = store_probe.version_inventory(endpoint, history_bucket, access, secret, base + "availability-batches/")
        [traffic] = [json.loads(s[len(CLOSED):]) for s in trace.splitlines() if s.startswith(CLOSED)]
        writes = verify_heartbeat_inventory(history, traffic["batches"])
        with binary.open("rb") as test:
            digest = hashlib.file_digest(test, "sha256").hexdigest()
        report = dict(binary_sha256=digest, version_all=version_all, backend=subprocess.check_output(
            ["rustfs", "--version"], text=True).splitlines()[0], checks=checks, history=history, heartbeat_writes=writes,
            clock=clock, seconds=elapsed, registration=joins, samples=rows)
        if storage_processes:
            report["processes"] = verify_storage(trace, rows, storage_processes)
        (out / "report.json").write_text(json.dumps(report, indent=2) + "\n")
        print("Serial registration through first verified response", joins)
        for row in rows:
            print(row["window"], {k: round(v, 2) for k, v in row["per_second"].items()})
        return rows
    finally:
        if server.poll() is None:
            server.terminate()
            try:
                server.wait(timeout=15)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rate", type=int, default=100, help="service assignments/sec, 1 to 1000")
    parser.add_argument("--idle-reads-under", type=int, help="exclusive fleet-wide idle GET + HEAD + LIST limit/s")
    parser.add_argument("--assignment-reads-per-thousand-under", type=int,
                        help="exclusive limit on combined resolve, confirm and admit reads per 1000 assignments")
    parser.add_argument("--production-archive", action="store_true",
                        help="use the default 10 s background archive interval instead of the 100 ms stress fixture")
    parser.add_argument("--storage-processes", type=int, choices=(4,), default=0,
                        help="launch four independent storage processes alongside the service coordinator")
    parser.add_argument("--version-all", action="store_true",
                        help="retain versions for every storage path in one bucket")
    args = parser.parse_args()
    if not 1 <= args.rate <= 1000:
        parser.error("--rate must be in 1..1000")
    if args.idle_reads_under is not None and args.idle_reads_under <= 0:
        parser.error("--idle-reads-under must be positive")
    limit = args.assignment_reads_per_thousand_under
    if limit is not None and limit <= 0:
        parser.error("--assignment-reads-per-thousand-under must be positive")
    os.umask(0o077)
    out = args.output.resolve()
    out.mkdir()
    with tempfile.TemporaryDirectory(prefix="store-", dir=out) as work:
        rows = run(args.binary.resolve(strict=True), out, args.rate, Path(work), args.version_all,
                   args.production_archive, args.storage_processes)
    if args.idle_reads_under is not None:
        check_idle_budget(rows[0], args.idle_reads_under)
    if limit is not None:
        check_assignment_budget(rows, limit)


if __name__ == "__main__":
    main()
