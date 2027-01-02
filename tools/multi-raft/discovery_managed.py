#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Run the catalog RPC, two-group repair and RustFS fault controls on one host."""

import argparse
from contextlib import contextmanager
import itertools
import json
import os
from pathlib import Path
import subprocess
import tempfile

import discovery_scale as scale
from discovery_evidence import require
from discovery_store import rustfs
import trial_clock


ROOT = Path(__file__).resolve().parents[2]
REPAIR = tuple(case for case in scale.SCALE if "::quorum_tests::" in case)
FAULTS = (
    "raft::discovery::service_owner_tests::mixed_issuer_progress_waits_for_service_boot_replacement",
    "raft::fleet_catalog::service_batches::tests::batch_reads_enter_the_catalog_clock_and_refuse_a_closed_owner",
    "raft::discovery::tests::a_missed_suspicion_notice_cannot_delay_or_reverse_down",
    "raft::discovery::tests::delayed_rumor_cannot_discard_a_current_probe_reply",
    "raft::discovery::tests::staggered_start_preserves_direct_partition_healing",
    "raft::discovery::tests::partition_rejoin_limits_silent_dials_and_preserves_direct_attempts",
)
STORE_CASES = (
    "service_registration::sdk::rustfs_generated_client_follows_live_scale_out_and_withdrawal",
    "service_registration::application::rustfs_lost_heartbeat_reply_recovers_without_a_catalog_revision",
    "service_registration::application::rustfs_replacement_rejects_the_interrupted_process_heartbeat",
    "service_registration::application::rustfs_bounded_grants_reject_a_dial_across_independent_revocation",
)
CATALOG = ("--test", "native_raft_fleet_catalog")


def measurements(output):
    rows = []
    expected = set(itertools.product(("active", "targeted_only"),
                                     ("ExactConnect", "NamedConnect", "NamedRpc"), (1, 4, 3)))
    for line in output.splitlines():
        if "named discovery " not in line:
            continue
        row = json.loads(line.split("named discovery ", 1)[1])
        key = row["mode"], row["path"], row["providers"]
        require(key in expected, "duplicate or unexpected catalog RPC window")
        expected.remove(key)
        require(row["scheduled"] == row["verified"] == 120 and row["failed"] == 0
                and row["callers"] == 1 and row["shared_reads"] is True
                and row["hits"] == [120 // key[2]] * key[2] and row["get_head"] > 0
                and 0 <= row["p50_us"] <= row["p95_us"] <= row["p99_us"] <= row["elapsed_us"],
                "invalid catalog RPC window")
        rows.append(row)
    require(not expected, "incomplete catalog RPC matrix")
    return rows


def execute(target, cases, env, record, *, ignored=True):
    # Each exact selector must run. A single aggregate pass can hide renamed cases.
    require(cases, "empty managed profile")
    command = ["cargo", "nextest", "run", "--locked", "--build-jobs", "2", "-p", "cellule",
               *target, "--run-ignored", "only" if ignored else "default", "--no-tests", "fail", "--no-capture",
               "--no-fail-fast", "--color", "never", "-E", " | ".join(f"test(={name})" for name in cases)]
    record["scheduled"] = list(cases)
    # The mixed-owner repair future exceeds libtest's default stack in debug builds.
    env = dict(os.environ if env is None else env)
    record["rust_min_stack"] = env.setdefault("RUST_MIN_STACK", str(8 * 1024 * 1024))
    result = subprocess.run(command, cwd=ROOT, env=env, text=True, capture_output=True)
    output = result.stdout + "\n" + result.stderr
    record["exit_code"] = result.returncode
    record["passed"] = [case for case in cases if any(
        line.lstrip().startswith("PASS ") and line.rstrip().endswith(" " + case)
        for line in output.splitlines())]
    record["unverified"] = [name for name in cases if name not in record["passed"]]
    if result.returncode or record["unverified"]:
        raise ValueError(f"managed qualification exited {result.returncode}, unverified {record['unverified']}")
    return output


@contextmanager
def isolated(root):
    with tempfile.TemporaryDirectory(dir=root) as tmp, rustfs(tmp) as (endpoint, bucket, access, secret):
        env = {k: v for k, v in os.environ.items()
               if not k.startswith(("AWS_", "CELLULE_CELL_GROUPS_RUSTFS_", "CELLULE_TEST_DISCOVERY_"))}
        yield dict(env, AWS_ACCESS_KEY_ID=access, AWS_SECRET_ACCESS_KEY=secret,
                   AWS_EC2_METADATA_DISABLED="true", CELLULE_CELL_GROUPS_RUSTFS_ENDPOINT=endpoint,
                   CELLULE_CELL_GROUPS_RUSTFS_BUCKET=bucket, CELLULE_CELL_GROUPS_RUSTFS_PREFIX="managed")


def run(root, report, hybrid):
    if hybrid:
        # Keep the large profile independent of the small local controls.
        with isolated(root) as env, trial_clock.observe() as clock:
            output = execute(("--lib",), (scale.ORIGIN_PROOF, *scale.LOAD), env,
                             report.setdefault("hybrid", {}))
            inventory = scale.retained_heartbeats(env, scale.LOAD)
            scale.reconcile_heartbeats(output, inventory)
            report["inventory"] = inventory
            report["measurements"] = scale.compare_load(output)
            scale.verify_recovery(output, load=True)
        trial_clock.verify(clock)
        report["clock"] = clock
        return
    output = execute(CATALOG, scale.NAMED_RPC, None, report.setdefault("catalog", {}))
    report["measurements"] = measurements(output)
    execute(("--lib",), FAULTS, None, report.setdefault("faults", {}), ignored=False)
    with isolated(root) as env:
        execute(CATALOG, STORE_CASES, env, report.setdefault("versioned_store", {}))
    execute(("--lib",), REPAIR, None, report.setdefault("repair", {}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--hybrid-load", action="store_true",
                        help="run the dedicated 996-service load profile with a private local RustFS")
    args = parser.parse_args()
    path = args.output.resolve()
    if path.is_relative_to(ROOT):
        parser.error("write evidence outside the checkout")
    report = dict(format=1, environment="local-loopback", machines=1, multi_machine_gate="open",
                  revision=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
                  dirty=bool(subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT)),
                  passed=False)
    with path.open("x") as artifact:
        try:
            run(path.parent, report, args.hybrid_load)
            report["passed"] = True
        finally:
            json.dump(report, artifact, indent=2)
    print("Local managed checks passed. Multi-machine gate open.")


if __name__ == "__main__":
    main()
