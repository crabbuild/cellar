# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Run the all-paths RF3 benchmark against a disposable local RustFS.

Build the optimized library test binary using the discovery-scale workflow
profile and cargo test --locked -p cellule --lib --no-run. Pass its executable
as --binary. Use a new --output directory outside the repository for each run.
HTTP counts include background requests, misses and conditional failures.
After shutdown, reconcile successful writes with retained versions and bytes.
Clean conditional rejections still count against request and payload budgets.
Each serial admission ends at its first verified application response. At
--rate 1000, 100 callers send hot bursts of 20 or evenly spaced uniform calls.
By default the exact callers and providers share a catalog. --reader-domains N
opens N independent caller catalogs and credentials in the same process. It
keeps the hot target exact and rotates uniform calls by service name. During
recovery each 996-process checkpoint uses one complete named rotation.
Add --read-relay to give each independent caller a separate reader leaf.
The trusted service relay opens its own catalog, and its S3 reads count.
Use --idle-reads-under 100 and --assignment-reads-per-thousand-under 50 to
enforce fleet and application budgets independently after all windows.
Use --rejoin to suspend all listeners before load and repair, then verify
all surviving processes and both repaired groups through staged Foca rejoin.
Use --interrupt-repair to suspend survivors in joint consensus, partition a
second voter, restore both majorities, throttle managed S3 trust reads past
expiry and restart the controller with the same pending movement. Both
profiles verify signed rejoin.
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
import rejoin_evidence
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


def relay_window(work, domains, active):
    """Validate relay-side S3 costs separately from individual mTLS traffic."""
    requests = work.get("relay_requests")
    phases = work.get("relay_phase_reads")
    if (not isinstance(requests, list) or len(requests) != domains
            or not isinstance(phases, list) or len(phases) != 2
            or any(type(n) is not int or n < 0 for n in phases) or bool(sum(phases)) != active):
        raise ValueError("Incomplete relay read evidence")
    for row in requests:
        if (not isinstance(row, list) or len(row) != 6 or any(type(n) is not int or n < 0 for n in row)
                or row[4:] != [0, 0] or (not active and any(row))):
            raise ValueError("Unexpected relay traffic or fallback")
    return phases, requests


def reader_window(window, work, rate, domains, relay=False):
    """Reconcile independent client reads and assignments against the schedule."""
    fields = {"reader_phase_reads", "resolution", "reader_hits", "reader_queued_dials"}
    if relay and not domains:
        raise ValueError("Relay requires independent callers")
    if not relay and {"relay_requests", "relay_phase_reads"}.intersection(work):
        raise ValueError("Unexpected relay evidence")
    if not domains:
        if fields.intersection(work):
            raise ValueError("Unexpected independent reader evidence")
        return None
    callers = min(rate, 100)
    if type(domains) is not int or not 1 <= domains <= callers:
        raise ValueError("More reader domains than scheduled callers")
    pairs = work.get("reader_phase_reads")
    active = window != "idle"
    if (not isinstance(pairs, list) or len(pairs) != domains
            or any(not isinstance(pair, list) or len(pair) != 2
                   or any(type(n) is not int or n < 0 for n in pair)
                   or bool(sum(pair)) != (active and not relay) for pair in pairs)):
        raise ValueError("Missing or inactive reader domain")
    shared, requests = relay_window(work, domains, active) if relay else ([0, 0], [])
    phases = work["assignment_phase_reads"]
    if ([sum(column) for column in zip(*pairs, shared)] != [phases["resolve"], phases["confirm"]]
            or bool(phases["admit"]) != active):
        raise ValueError("Unaccounted client or provider reads")
    if not active:
        if (fields - {"reader_phase_reads"}).intersection(work):
            raise ValueError("Reader assignments during idle")
        return None
    hits = work.get("reader_hits")
    waits = work.get("reader_queued_dials")
    hot = window == "hot"
    if (work.get("resolution") != ("exact" if hot else "named")
            or not isinstance(waits, list) or len(waits) != domains
            or not isinstance(hits, list) or len(hits) != domains):
        raise ValueError("Missing reader routing evidence")
    for reader, counts in enumerate(hits):
        expected = sum(len(range(caller, rate * 30, callers)) for caller in range(reader, callers, domains))
        if relay:
            resolve, confirm, pages, handshakes, _, _ = requests[reader]
            # Only simultaneous hot requests on the same reader may group.
            single = len(range(reader, callers, domains)) == 1
            if (not 1 <= resolve <= expected or not 1 <= confirm <= expected
                    or ((single or not hot) and (resolve != expected or confirm != expected))
                    or (hot and pages) or (not hot and not 1 <= pages <= expected)
                    or not 1 <= handshakes <= resolve + confirm + pages):
                raise ValueError("Relay traffic disagrees with the assignment schedule")
        # Each caller has at most one outstanding assignment. Only a named
        # reader with more than 32 callers can exhaust its dial capacity.
        limit = 0 if hot or len(range(reader, callers, domains)) <= 32 else expected
        if type(waits[reader]) is not int or not 0 <= waits[reader] <= limit:
            raise ValueError("Impossible queued dial count")
        if (not isinstance(counts, list) or len(counts) != 996
                or any(type(n) is not int or n < 0 for n in counts)
                or sum(counts) != expected or (hot and counts[0] != expected)
                or (not hot and max(counts) - min(counts) > 1)):
            raise ValueError("Reader rotation disagrees with the provider roster or schedule")
    totals = [sum(column) for column in zip(*hits)]
    if not hot and rate == 1000 and not min(totals):
        raise ValueError("Named traffic missed providers at full load")
    summary = dict(domains=domains, providers=sum(n > 0 for n in totals), peak=max(totals), queued=sum(waits),
                   minimum=min(totals), client_reads=sum(map(sum, pairs)), server_reads=phases["admit"])
    if relay:
        resolve, confirm, pages, handshakes, _, _ = map(sum, zip(*requests))
        summary.update(relay_reads=sum(shared), resolves=resolve, confirms=confirm, pages=pages, handshakes=handshakes)
    return summary


def reader_rounds(output, domains, rejoin, interrupted):
    """Tie each rotation to the incident or rejoin interval where it ran."""
    actual = [line for line in output.splitlines() if line.startswith("verified named round ")]
    stages = []
    if domains and interrupted:
        stages.extend([("repair interrupted: 999 listeners", "repair interrupted: verified 996"),
                       ("repair second loss: reconciled original", "repair SlowDown:")])
    if domains and (rejoin or interrupted):
        stages.extend([("all-paths start rejoin", "rejoin Suspended: verified 996"),
                       ("resumed 401 of 999 owners", "rejoin Rejoining: verified 996"),
                       ("verified rejoin convergence ", "rejoin Converged: verified 996")])
    if len(actual) != len(stages):
        raise ValueError("Missing or extra independent named rounds")
    cursor = 0
    for turn, (begin, end) in enumerate(stages):
        proof = f"verified named round {turn} reader {turn % domains} unique original processes 996"
        first = output.find(begin, cursor)
        pos = output.find(proof, cursor)
        last = output.find(end, cursor)
        if actual[turn] != proof or not cursor <= first < pos < last:
            raise ValueError("Incomplete or misplaced independent named round")
        cursor = last


def rates(sample, rate, production_archive=False, *, interrupted=False, reader_domains=0, relay=False):
    duration = sample["elapsed_ms"] / 1000
    if duration <= 0:
        raise ValueError("Missing observation interval")
    http = sample["http"]
    totals = collections.Counter()
    for counts in http["attempts"].values():
        if any(type(value) is not int or value < 1 for value in counts.values()):
            raise ValueError("Invalid request counters")
        totals.update(counts)
    statuses = http["statuses"]
    injected = http.get("injected_slow_down", 0)
    if interrupted and sample["window"] == "repair":
        if (type(injected) is not int or not 3 <= injected <= http["attempts"].get("fleet_head", {}).get("GET", 0)
                or injected != statuses.get("503") or sample["elapsed_ms"] < 5000):
            raise ValueError("Incomplete managed trust throttling evidence")
    elif "injected_slow_down" in http or "503" in statuses:
        raise ValueError("Unexpected throttling outside interrupted repair")
    if (set(totals) - {"GET", "HEAD", "LIST", "PUT", "POST", "DELETE"} or http["pending"]
            or any(type(n) is not int or n < 1 for n in statuses.values())
            or sum(totals.values()) != sum(statuses.values()) + http["cancelled"]
            or any(not 200 <= int(s) < 500 or int(s) in (401, 403, 429) for s in statuses if s != "503")):
        raise ValueError("Unaccounted or failed HTTP requests")
    # A dead-node collector conditionally writes the old key. Its PUT is
    # still charged above, but cannot count as a surviving host's renewal.
    tombstones = http.get("lease_tombstones")
    puts = http["attempts"].get("lease", {}).get("PUT", 0)
    if type(tombstones) is not int or not 0 <= tombstones <= puts:
        raise ValueError("Invalid lease tombstone accounting")
    live_puts = puts - tombstones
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
        expected = dict(groups=2, receipts=4, archive_interval_ms=interval)
        if interrupted:
            expected["interruption"] = dict(assignments=2 * 996, quorum_writes=20, joint_groups=2)
        if work != expected:
            raise ValueError("Incomplete repair")
    elif sample["window"] == "rejoin":
        attempts = http["attempts"]
        expected = dict(archive_interval_ms=interval, assignments=3 * 996, load_replays=120,
                        quorum_writes=12, exact_replays=12, linearizable_reads=12)
        if interrupted:
            expected["repair_replays"] = 20
        if (work != expected
                or sample["leases_renewed"] != 3 or live_puts < 3
                or attempts.get("heartbeat", {}).get("PUT", 0) < 32
                or attempts.get("fleet_head", {}).get("GET", 0) < 1
                or attempts.get("fleet_head", {}).get("PUT", 0) < 999):
            raise ValueError("Incomplete S3 rejoin workload, lease or publication evidence")
    else:
        active = sample["window"] != "idle"
        if (duration < 30 or sample["leases_renewed"] != 4 or work["managed_trust_reads"] <= 0
                or work["assignments"] != (rate * 30 if active else 0)
                or work["quorum_writes"] != (60 if active else 0)
                or http["attempts"].get("heartbeat", {}).get("PUT", 0) < 1
                or live_puts < 4
                or http["attempts"].get("fleet_head", {}).get("GET", 0) < 1):
            raise ValueError("Incomplete lease, trust, heartbeat or application evidence")
    reads = sum(totals[k] for k in ("GET", "HEAD", "LIST"))
    writes = sum(totals[k] for k in ("PUT", "POST", "DELETE"))
    if sample["window"] not in ("repair", "rejoin"):
        phases = work.get("assignment_phase_reads")
        observed = work.get("assignment_reads")
        gates = http["attempts"].get("service_grant", {}).get("GET", 0)
        if (not isinstance(phases, dict) or set(phases) != {"resolve", "confirm", "admit"}
                or any(type(v) is not int or v < 0 for v in phases.values())
                or type(observed) is not int or observed != sum(phases.values())
                or not gates <= observed <= reads or bool(gates) != active or bool(observed) != active):
            raise ValueError("Incomplete or inconsistent assignment read evidence")
        summary = reader_window(sample["window"], work, rate, reader_domains, relay)
        if summary:
            sample["reader_summary"] = summary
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


def verify(output, rate, production_archive=False, *, rejoin=False, interrupted=False, reader_domains=0, relay=False):
    if rejoin and interrupted:
        raise ValueError("Only one suspension point can be selected")
    reader_rounds(output, reader_domains, rejoin, interrupted)
    starts = [s for s in output.splitlines() if s.startswith("started independent service read relay")]
    stops = [s for s in output.splitlines() if s.startswith("verified service read relay stopped")]
    if (starts != ([f"started independent service read relay for {reader_domains} callers"] if relay else [])
            or stops != (["verified service read relay stopped and joined"] if relay else [])
            or (relay and not output.find(starts[0]) < output.find(WINDOW) <= output.rfind(WINDOW)
                < output.find(stops[0]) < output.find("verified 996 withdrawals"))):
        raise ValueError("Missing or misplaced relay lifecycle evidence")
    rows = [rates(json.loads(s[len(WINDOW):]), rate, production_archive, interrupted=interrupted,
                  reader_domains=reader_domains, relay=relay)
            for s in output.splitlines() if s.startswith(WINDOW)]
    expected = ["idle", "hot", "uniform", "repair"]
    if rejoin or interrupted:
        expected.append("rejoin")
    if [r["window"] for r in rows] != expected:
        raise ValueError("Missing, duplicate or misplaced S3 window")
    if rejoin or interrupted:
        # Both steady-state profiles require the scheduled heartbeat savings.
        # Only a suspended fleet precludes automatic generation changes.
        for row in rows[:3]:
            attempts = row["http"]["attempts"]
            if rejoin and any(method in attempts["fleet_head"] for method in ("PUT", "POST", "DELETE")):
                raise ValueError("Fleet head mutation during suspended steady state")
            # Compare to the unbatched schedule of one PUT per service every 5 s.
            if attempts["heartbeat"]["PUT"] * 50_000 > 996 * row["elapsed_ms"]:
                raise ValueError("Heartbeat attempts exceeded 10% of the individual schedule")
    for proof in ("verified 996 service-only publications outside the managed roster",
                  "verified automatic heartbeat takeover shards=32 epoch=2",
                  "verified automatic heartbeat takeover shards=32 epoch=3",
                  "verified two repaired RF3 groups, four cell receipts and terminal removal",
                  r"verified 996 current service heartbeats after repair, minimum sequence (?:[2-9]|[1-9]\d+)",
                  r"verified 996 withdrawals in \d+ ms, 0 services retained"):
        if sum(bool(re.fullmatch(proof, s)) for s in output.splitlines()) != 1:
            raise ValueError("Missing or repeated proof: " + proof)
    return rows


def check_assignment_budget(rows, limit):
    failures = []
    for row in rows:
        if row["window"] in ("hot", "uniform"):
            work = row["workload"]
            if work["assignment_reads"] * 1000 >= limit * work["assignments"]:
                failures.append(f"{row['window']} exceeded the assignment read budget of <{limit}/1000 "
                                f"with {work['assignment_reads']} reads for {work['assignments']} assignments")
    if failures:
        raise ValueError(", ".join(failures))


def check_idle_budget(idle, limit):
    # Compare exact totals. Rounding a rate at the threshold changes the result.
    reads = sum(idle["totals"].get(k, 0) for k in ("GET", "HEAD", "LIST"))
    if reads * 1000 >= limit * idle["elapsed_ms"]:
        raise ValueError(f"Expected idle reads/s below {limit}, saw {reads} reads in {idle['elapsed_ms']} ms")


def reconcile_history(history, attempts):
    """Count every PUT. Only a definite CAS rejection explains an absent version."""
    client = ("puts", "conditional_puts", "conflicts", "confirmed_puts",
              "attempted_write_bytes", "confirmed_write_bytes", "rejected_write_bytes")
    provider = ("objects", "min_versions", "versions", "current_bytes", "historical_bytes")
    for record, fields in ((attempts, client), (history, provider)):
        if not isinstance(record, dict) or any(type(record.get(k)) is not int or record[k] < 0 for k in fields):
            raise ValueError("Missing or invalid heartbeat accounting")
    if (history["objects"] != 32 or history["min_versions"] < 2
            or history["versions"] < history["objects"] * history["min_versions"]
            or history["current_bytes"] < history["objects"]
            or history["historical_bytes"] < history["versions"] - history["objects"]):
        raise ValueError("Incomplete provider heartbeat history")
    if (attempts["conditional_puts"] != attempts["puts"]
            or attempts["puts"] != attempts["confirmed_puts"] + attempts["conflicts"]
            or attempts["attempted_write_bytes"] != attempts["confirmed_write_bytes"] + attempts["rejected_write_bytes"]
            or attempts["rejected_write_bytes"] < attempts["conflicts"]
            or (not attempts["conflicts"] and attempts["rejected_write_bytes"])):
        raise ValueError("Unresolved heartbeat PUT outcomes or payloads")
    if (history["versions"] != attempts["confirmed_puts"]
            or history["current_bytes"] + history["historical_bytes"] != attempts["confirmed_write_bytes"]):
        raise ValueError("Provider heartbeat history differs from confirmed PUTs or bytes")


def address():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return "127.0.0.1:" + str(sock.getsockname()[1])


def run(binary, out, rate, work, version_all=False, production_archive=False, *, rejoin=False,
        interrupted=False, reader_domains=0, relay=False):
    test_name = rejoin_evidence.RUSTFS_REJOIN if rejoin else TEST
    if interrupted:
        test_name = rejoin_evidence.RUSTFS_INTERRUPTED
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
        if reader_domains:
            env["CELLULE_BENCH_READER_DOMAINS"] = str(reader_domains)
        if relay:
            env["CELLULE_BENCH_READ_RELAY"] = "1"
        start = time.monotonic()
        with trial_clock.observe() as clock, (work / "events").open("w+") as events:
            result = subprocess.run(
                [binary, "--exact", "--test-threads=1", "--format=pretty", "--color=never",
                 "--ignored", "--nocapture", test_name], env=env, stderr=events, stdout=subprocess.PIPE,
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
        discovery_scale.verify(result.stdout, [test_name])
        joins = registration(trace)
        trial_clock.verify(clock)
        if server.poll() is not None:
            raise RuntimeError("Private store lost during trial")
        rows = verify(trace, rate, production_archive, rejoin=rejoin, interrupted=interrupted,
                      reader_domains=reader_domains, relay=relay)
        if rejoin or interrupted:
            recovery = rejoin_evidence.trial(trace + "\n" + result.stdout, 7, rustfs=True, interrupted=interrupted)
        # The independent version inventory is outside all timed windows.
        base = prefix + "/full-fleet/materialized/tenant/hosts/raft/" + "01" * 16 + "/fleet/"
        history = store_probe.version_inventory(endpoint, history_bucket, access, secret, base + "availability-batches/")
        [traffic] = [json.loads(s[len(CLOSED):]) for s in trace.splitlines() if s.startswith(CLOSED)]
        attempts = traffic["batches"]
        # The disposable provider is removed even on failure. Preserve both
        # sides of the audit without retaining bucket names or credentials.
        audit = dict(history=history, attempts=attempts)
        (out / "heartbeat-audit.json").write_text(json.dumps(audit, indent=2) + "\n")
        reconcile_history(history, attempts)
        with binary.open("rb") as test:
            digest = hashlib.file_digest(test, "sha256").hexdigest()
        report = dict(binary_sha256=digest, version_all=version_all, backend=subprocess.check_output(
            ["rustfs", "--version"], text=True).splitlines()[0], checks=checks, history=history,
            heartbeat_attempts=attempts, clock=clock, seconds=elapsed, registration=joins, samples=rows,
            independent_reader_domains=reader_domains, read_relay=relay)
        if rejoin or interrupted:
            report["rejoin"] = recovery
        (out / "report.json").write_text(json.dumps(report, indent=2) + "\n")
        print("Serial registration through first verified response", joins)
        for row in rows:
            print(row["window"], {k: round(v, 2) for k, v in row["per_second"].items()})
            if "reads_per_assignment" in row:
                print("Application reads per 1000", row["window"], round(1000 * row["reads_per_assignment"], 2),
                      "grant GETs in window", row["http"]["attempts"]["service_grant"]["GET"])
            if "reader_summary" in row:
                print("Independent readers", row["window"], row["reader_summary"])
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
    parser.add_argument("--reader-domains", type=int,
                        help="independent caller catalogs with named uniform traffic, 1 to min(rate, 100)")
    parser.add_argument("--read-relay", action="store_true",
                        help="use a separately authenticated service relay with --reader-domains")
    parser.add_argument("--idle-reads-under", type=int, help="exclusive fleet-wide idle GET + HEAD + LIST limit/s")
    parser.add_argument("--assignment-reads-per-thousand-under", type=int,
                        help="exclusive limit on combined resolve, confirm and admit reads per 1000 assignments")
    parser.add_argument("--production-archive", action="store_true",
                        help="use the default 10 s background archive interval instead of the 100 ms stress fixture")
    outage = parser.add_mutually_exclusive_group()
    outage.add_argument("--rejoin", action="store_true",
                        help="suspend Foca before load, repair both groups, then resume all 999 survivors")
    outage.add_argument("--interrupt-repair", action="store_true",
                        help="suspend Foca during joint consensus, partition a second voter, restore quorum, "
                             "expire managed trust via S3 SlowDown, restart the controller, replay writes and rejoin")
    parser.add_argument("--version-all", action="store_true",
                        help="retain versions for every storage path in one bucket")
    args = parser.parse_args()
    if not 1 <= args.rate <= 1000:
        parser.error("--rate must be in 1..1000")
    if args.reader_domains is not None and not 1 <= args.reader_domains <= min(args.rate, 100):
        parser.error("--reader-domains must be in 1..min(rate, 100)")
    if args.read_relay and not args.reader_domains:
        parser.error("--read-relay requires --reader-domains")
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
                   args.production_archive, rejoin=args.rejoin, interrupted=args.interrupt_repair,
                   reader_domains=args.reader_domains or 0, relay=args.read_relay)
    if args.idle_reads_under is not None:
        check_idle_budget(rows[0], args.idle_reads_under)
    if limit is not None:
        check_assignment_budget(rows, limit)


if __name__ == "__main__":
    main()
