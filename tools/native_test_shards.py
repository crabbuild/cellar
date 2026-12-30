#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Run the serial native CI campaign in parallel shards, or its quick targets at once.

The campaign tests every library and test target of the workspace except the
packages that embed Python or JavaScript engines. Each shard keeps the
campaign's package and feature selection, so Cargo resolves the same features
and builds the same artifacts, and runs only its own targets. `check` fails
unless every campaign target runs in exactly one shard. A SPLIT target needs
longer than one job may run; each shard runs a round-robin share of its listed
tests by exact name. Every test still runs once, serially, with its own
deadlines unchanged. `quick` runs every campaign target outside SLOW for pull
requests. `raft` names the shards that durability pull requests also run.
"""

import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import threading
import time

EXCLUDED = ("cellule-python", "cellule-javascript", "cellule-rpc-qualification")
# The opt-in RPC qualifier owns every guest runtime, including V8; keep the
# native campaign independent of JavaScript engines.
CAMPAIGN = ["cargo", "test", "--workspace", *(arg for name in EXCLUDED for arg in ("--exclude", name)),
            "--all-features"]
# Fleet fixtures own concurrent runtimes and short authority leases, so cases
# run serially. Continue past a failing binary to reach every test.
SERIAL = ["--locked", "--no-fail-fast", "--", "--test-threads=1"]
# Default-feature unit tests of two performance binaries. They rebuild the host,
# so a shard with time to spare runs them.
PERF = ["cargo", "test", "-p", "cellule"]
PERF_TARGETS = ["--bin=cellule-perf-cells", "--bin=cellule-perf-load"]
PERF_SHARD = 5
SPLIT = ("native_cell_groups_primitives",)
# Live Raft and cell-group fixtures. Pull requests run the slow ones only for
# durability changes.
RAFT = re.compile(r"--test=native_(?:cell_group|raft)")
# Targets that take over ten seconds on a hosted runner, or whose live fixtures
# have failed there intermittently. Pull requests run every other campaign
# target, so a new test target runs on them until it is listed here.
SLOW = """
    --bin=cellule-perf-baseline --bin=cellule-perf-raft
    --test=child_execution --test=native_cell_groups_archive
    --test=native_cell_groups_archive_controller --test=native_cell_groups_catalog
    --test=native_cell_groups_disaster --test=native_cell_groups_docker
    --test=native_cell_groups_execution --test=native_cell_groups_faults
    --test=native_cell_groups_harness --test=native_cell_groups_hibernate
    --test=native_cell_groups_managed --test=native_cell_groups_primitives
    --test=native_cell_groups_public --test=native_cell_groups_reads
    --test=native_cell_groups_release --test=native_cell_groups_routing_optimization
    --test=native_cell_groups_scheduler --test=native_cell_groups_snapshot
    --test=native_cell_groups_split_merge --test=native_cell_groups_transition_service
    --test=native_cell_groups_transitions --test=native_cli --test=native_concurrency
    --test=native_daemon --test=native_dev --test=native_event_stream --test=native_log
    --test=native_node --test=native_raft_archive --test=native_raft_daemon
    --test=native_raft_directory --test=native_raft_fleet_permits --test=native_raft_rooted
    --test=native_transactions --test=sandbox_fleet --test=streaming --test=supervise
    --test=supervision --test=supervision_fleet
"""
# More failures than this point at a regression, which a rerun would only repeat.
RERUN_LIMIT = 10
FAILED, FAILED_AGAIN, PASSED = "failed", "failed again when rerun", "passed when rerun"
# cellule-recovery-tests reuses these test names, so each selector runs one
# target from each package. Any other selector must pick exactly one target.
SHARED = frozenset({"--test=native_raft_archive", "--test=native_raft_daemon", "--test=native_raft_rooted"})
SHARDS = (
    # Unit tests of libraries and binaries, and the smaller packages' tests.
    """
    --lib
    --bin=axum-host --bin=cellule --bin=cellule-bindings-example --bin=cellule-cloudflare-counter
    --bin=cellule-dashboard --bin=cellule-egress --bin=cellule-example-container-peer
    --bin=cellule-example-embedded --bin=cellule-example-streams --bin=cellule-host
    --bin=cellule-native-container --bin=cellule-native-counter --bin=cellule-native-examples
    --bin=cellule-native-websocket --bin=cellule-perf-baseline --bin=cellule-perf-cell-group
    --bin=cellule-perf-cells --bin=cellule-perf-fault-cells --bin=cellule-perf-load --bin=cellule-perf-raft
    --bin=cellule-perf-storage --bin=cellule-primitive-coverage --bin=cellule-primitive-port-controller
    --bin=cellule-raft-counter --bin=cellule-raft-effects --bin=cellule-rpc-codegen --bin=cellule-sandboxd
    --bin=cellule-streaming-example --bin=cellule-xtask --bin=export-openapi --bin=fleetcare-daemon
    --bin=fleetcare-embedded --bin=fleetcare-load --bin=fleetcare-publish --bin=fleetcare-raft
    --test=alarm_reset --test=application --test=bindings --test=body --test=builder --test=call_order
    --test=capture_scan
    --test=cell_id --test=checkpoint_scheduling --test=child_execution --test=clone --test=cloudflare_live
    --test=committed_image --test=console --test=descriptor_admission --test=disposable_capture
    --test=durability --test=e2b --test=errors --test=event_context --test=event_interleavings
    --test=events --test=exposure
    --test=extent_apply --test=extent_file --test=extent_image --test=extent_observer
    --test=extent_remote_workspace --test=extent_store --test=extent_tree --test=extent_workspace
    --test=extent_workspace_admission --test=extractors --test=file_lock
    --test=fleet_placement --test=follower_policy --test=generated_client
    --test=generation_receive --test=host_activity --test=host_parity --test=host_windows
    --test=hosted_providers --test=json --test=lifecycle --test=named_allocations
    --test=node_lease_readback --test=openapi --test=pattern --test=primitives --test=private_clone
    --test=providers --test=raft_command --test=raft_fleet_ledger --test=raft_fleet_repair
    --test=raft_fleet_scale_in --test=raft_fleet_topology --test=replacement --test=replicated_syncs
    --test=restore_inventory --test=routing_cache --test=rpc_control_allocation
    --test=rpc_response_ownership --test=sandbox_fleet --test=sdk_events --test=service --test=sql
    --test=startup_confirmation --test=stream_snapshot --test=stream_snapshot_cache --test=streaming
    --test=streams --test=supervision --test=supervision_fleet --test=unkernel --test=vercel --test=web
    --test=websocket
    """,
    # Cell-group fixtures, fence to hibernate.
    """
    --test=native_cell_group_fence --test=native_cell_groups_archive
    --test=native_cell_groups_archive_controller --test=native_cell_groups_catalog
    --test=native_cell_groups_contracts --test=native_cell_groups_disaster
    --test=native_cell_groups_docker --test=native_cell_groups_effects
    --test=native_cell_groups_execution --test=native_cell_groups_faults
    --test=native_cell_groups_harness --test=native_cell_groups_hibernate
    """,
    # Cell-group fixtures, host to transition service.
    """
    --test=native_cell_groups_host --test=native_cell_groups_managed --test=native_cell_groups_reads
    --test=native_cell_groups_routing_optimization --test=native_cell_groups_scheduler
    --test=native_cell_groups_snapshot --test=native_cell_groups_storage
    --test=native_cell_groups_transition_service
    """,
    # Raft hosts, fleets and recovery, and the cell-group fixtures that outgrew shard 3.
    """
    --test=native_cell_groups_public --test=native_cell_groups_release
    --test=native_cell_groups_split_merge --test=native_cell_groups_transitions
    --test=native_raft_archive --test=native_raft_contract --test=native_raft_daemon
    --test=native_raft_directory --test=native_raft_execution --test=native_raft_extents
    --test=native_raft_fleet_catalog --test=native_raft_fleet_enrollment
    --test=native_raft_fleet_operator --test=native_raft_fleet_permits --test=native_raft_host
    --test=native_raft_ltx --test=native_raft_ltx_batch --test=native_raft_rooted
    --test=native_raft_runtime --test=native_raft_snapshot --test=native_raft_storage
    --test=native_raft_storage_batch --test=native_raft_transport --test=retained_root_query
    """,
    # Native host fixtures, actor to execution, and the remaining host tests.
    """
    --test=allocator_startup --test=event_stream_policy --test=event_stream_tokens
    --test=idle_object_requests --test=native_actor --test=native_artifacts --test=native_asset_hosts
    --test=native_assets_cache --test=native_blob
    --test=native_body --test=native_bound_websocket --test=native_call_order --test=native_cell_limits
    --test=native_cell_storage
    --test=native_cells --test=native_cli --test=native_concurrency --test=native_container_egress
    --test=native_container_packages --test=native_container_runtime --test=native_containers
    --test=native_counter --test=native_cron
    --test=native_daemon --test=native_dev --test=native_domains --test=native_egress
    --test=native_event_log --test=native_event_stream --test=native_events --test=native_execution
    --test=native_execution_controller --test=native_external_ingress --test=projection_recovery
    --test=raft_cell_group_payloads --test=supervise --test=typed_rpc_profile
    """,
    # Native host fixtures, facets to workflow.
    """
    --test=native_facets --test=native_filesystem --test=native_html_rewriter --test=native_http_buffer
    --test=native_identifiers --test=native_kv --test=native_loader --test=native_loader_policy
    --test=native_local_store --test=native_log --test=native_log_protocol --test=native_loopback
    --test=native_node --test=workerd_native --test=native_outbound_websocket --test=native_outbox
    --test=native_peer_bootstrap --test=native_queue
    --test=native_replication --test=native_replication_reload --test=native_rpc_check
    --test=native_rpc_decode_allocation --test=native_rpc_failure_provenance
    --test=native_rpc_reply_allocation --test=native_rpc_response --test=native_runtime
    --test=native_runtime_policy --test=native_sockets --test=native_sql --test=native_storage
    --test=native_streams --test=native_transactions --test=native_typed_rpc --test=native_web
    --test=native_websocket --test=native_websocket_opening --test=native_workflow
    --test=native_workflow_cell
    """,
)
# Cargo names each failed target. libtest lists that target's failed tests just
# before; a crashed or harness-free target lists none.
FAILED_TARGET = re.compile(r"^error: test failed, to rerun pass `(?:-p \S+ )?--(lib|bin|test)(?: (\S+))?`", re.M)
FAILED_TESTS = re.compile(r"^failures:\n((?:    \S+\n)+)\ntest result: FAILED", re.M)
LIBRARY_KINDS = {"lib", "rlib", "dylib", "cdylib", "staticlib", "proc-macro"}
SELECTOR = re.compile(r"--lib|--(bin|test|example|bench)=[\w-]+")


class ShardError(Exception):
    pass


def require(condition, message):
    if not condition:
        raise ShardError(message)


def campaign_targets(metadata):
    """Every (package, kind, name) target of the campaign's packages, and those it tests."""
    members = set(metadata["workspace_members"])
    every, tested = set(), set()
    for package in metadata["packages"]:
        if package["id"] not in members or package["name"] in EXCLUDED:
            continue
        for target in package["targets"]:
            kind = "lib" if LIBRARY_KINDS & set(target["kind"]) else target["kind"][0]
            if kind == "custom-build":
                continue
            every.add((package["name"], kind, target["name"]))
            # `--lib` tests every library; `--tests` adds every `test = true` target.
            if kind == "lib" or target["test"]:
                tested.add((package["name"], kind, target["name"]))
    return every, tested


def select(every, selector):
    """The targets one Cargo selector picks across the campaign's packages."""
    kind, _, name = selector.removeprefix("--").partition("=")
    return {target for target in every if target[1] == kind and name in ("", target[2])}


def quick(metadata, slow, kind=None):
    """Selectors for every campaign target but the slow ones, each of which must exist.

    `kind` narrows them to the library and binary "unit" tests or the
    "integration" tests.
    """
    _, tested = campaign_targets(metadata)
    skipped = set()
    for selector in slow.split():
        chosen = select(tested, selector)
        require(chosen, f"SLOW names no campaign target: {selector}")
        skipped |= chosen
    named = sorted({f"--{target}={name}" for _, target, name in tested - skipped if target != "lib"})
    return [selector for selector in ("--lib", *named)
            if kind is None or selector.startswith("--test=") == (kind == "integration")]


def raft(shards):
    """The numbers of the shards that hold a live Raft or cell-group target."""
    return [number for number, shard in enumerate(shards, 1)
            if any(RAFT.match(selector) for selector in shard.split())]


def describe(targets):
    return ", ".join(f"{package} {kind} {name}" for package, kind, name in sorted(targets))


def plan(metadata, shards, split, shared):
    """Each shard's selectors, once every campaign target runs in exactly one shard."""
    every, tested = campaign_targets(metadata)
    shards = [shard.split() for shard in shards]
    require(shards and all(shards), "Every shard needs targets")
    runs = Counter()
    multiple = set()
    for selector in [selector for shard in shards for selector in shard] + [f"--test={name}" for name in split]:
        require(SELECTOR.fullmatch(selector), f"Invalid target selector {selector}")
        chosen = select(every, selector)
        require(chosen, f"{selector} selects no target of the campaign's packages")
        require(chosen <= tested, f"{selector} selects targets the campaign does not test: {describe(chosen - tested)}")
        if selector != "--lib" and len(chosen) > 1:
            multiple.add(selector)
        runs.update(chosen)
    require(multiple <= shared,
            f"Selectors pick targets in several packages without a SHARED entry: {', '.join(sorted(multiple - shared))}")
    require(shared <= multiple,
            f"SHARED selectors must each pick targets in several packages: {', '.join(sorted(shared - multiple))}")
    repeated = {target for target, count in runs.items() if count > 1}
    require(not repeated, f"Targets run in more than one shard: {describe(repeated)}")
    missing = tested - set(runs)
    require(not missing, f"Assign these campaign targets to one shard in {Path(__file__).name}: {describe(missing)}")
    return shards


def shares(names, count):
    """Split listed test names round-robin, after proving each runs in exactly one share."""
    names = sorted(names)
    require(names and len(set(names)) == len(names), "A split target needs uniquely named tests")
    result = [names[index::count] for index in range(count)]
    require(sorted(name for share in result for name in share) == names, "Shares must cover each test once")
    return result


class Timings:
    """Per-binary and per-test wall time, read from Cargo's and libtest's serial output."""

    RUNNING = re.compile(r"\s*Running (?:unittests )?\S+ \((?:.*/)?([^/)]+?)(?:-[0-9a-f]{16})?\)")
    START = re.compile(r"test (\S+) \.\.\. ")
    RESULT = re.compile(r"test result: ")

    def __init__(self):
        self.binaries, self.tests = [], []
        self.current = self.started = None
        self.line, self.seen = "", False

    def observe(self, text, now):
        for piece in re.split(r"(\n)", text):
            if piece == "\n":
                self.line, self.seen = "", False
                continue
            self.line += piece
            if self.seen:
                continue
            # With one test thread, libtest flushes `test NAME ... ` as each test starts.
            if match := self.START.match(self.line):
                self.finish(now)
                self.current, self.started = match[1], now
            elif match := self.RUNNING.match(self.line):
                self.close(now)
                self.binaries.append([match[1], now, None])
            elif self.RESULT.match(self.line):
                self.close(now)
            else:
                continue
            self.seen = True

    def finish(self, now):
        if self.current is not None:
            binary = self.binaries[-1][0] if self.binaries else None
            self.tests.append({"binary": binary, "test": self.current, "seconds": round(now - self.started, 3)})
        self.current = None

    def close(self, now):
        """End the running test and binary; harness-free binaries end at the next one."""
        self.finish(now)
        if self.binaries and self.binaries[-1][2] is None:
            self.binaries[-1][2] = now

    def report(self):
        return {"binaries": [{"binary": name, "seconds": round(end - start, 3)}
                             for name, start, end in self.binaries if end is not None],
                "tests": self.tests}


def failures(output):
    """Each failed target's selector and the failed tests it listed, from a test command's output."""
    found, start = [], 0
    for target in FAILED_TARGET.finditer(output):
        listed = FAILED_TESTS.findall(output, start, target.start())
        selector = f"--{target[1]}={target[2]}" if target[2] else f"--{target[1]}"
        found.append((selector, listed[-1].split() if listed else []))
        start = target.end()
    return found


def execute(argv, timings=None, capture=False, env=None):
    """Run one command, echoing it first; return its exit code and its output if read."""
    print("+", shlex.join(argv), flush=True)
    if capture:
        result = subprocess.run(argv, stdout=subprocess.PIPE, text=True, env=env)
        return result.returncode, result.stdout
    if timings is None:
        return subprocess.run(argv, env=env).returncode, None
    process = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=env)
    chunks = []

    def relay():
        for chunk in iter(lambda: process.stdout.read1(65536), b""):
            sys.stdout.buffer.write(chunk)
            sys.stdout.flush()
            chunks.append(chunk)
            timings.observe(chunk.decode(errors="replace"), time.monotonic())

    # A leaked fixture process may hold the pipe open after Cargo exits; stop
    # relaying rather than waiting for it.
    reader = threading.Thread(target=relay, daemon=True)
    reader.start()
    code = process.wait()
    reader.join(timeout=30)
    if reader.is_alive():
        print("Test output is still open after Cargo exited; its timings are incomplete", flush=True)
    else:
        timings.close(time.monotonic())
    return code, b"".join(chunks).decode(errors="replace")


def command(base, selectors, names=()):
    """One serial test command; without names it runs every test of its targets."""
    return [*base, *selectors, *SERIAL, *(["--exact", *names] if names else [])]


def test(commands, rerun=False):
    """Run (base, selectors, names, environment) test commands; return their durations and whether any failed.

    With `rerun`, each failed test runs once more by itself. One that passes
    then does not fail the run, but is still reported.
    """
    timings, failed = Timings(), []
    for base, selectors, names, env in commands:
        code, output = execute(command(base, selectors, names), timings, env=env)
        if code != 0:
            # Cargo names no target when it stops before the tests, as a failed build does.
            failed += [(base, env, *failure) for failure in failures(output) or [(None, [])]]
    failed = [(base, env, selector, name) for base, env, selector, names in failed for name in names or [None]]
    results = []
    for base, env, selector, name in failed:
        outcome = FAILED
        if rerun and selector and len(failed) <= RERUN_LIMIT:
            again = Timings()
            code, _ = execute(command(base, [selector], [name] if name else []), again, env=env)
            ran = name is None or any(entry["test"] == name for entry in again.tests)
            outcome = PASSED if code == 0 and ran else FAILED_AGAIN
        results.append((selector or "(no target)", name or "(whole target)", outcome))
    summarize(results)
    return timings.report(), any(outcome != PASSED for *_, outcome in results)


def summarize(results):
    """Report failed tests as annotations and in the GitHub job summary."""
    for selector, name, outcome in results:
        print(f"::{'warning' if outcome == PASSED else 'error'} title=Native test {outcome}::{selector} {name}", flush=True)
    if results and (path := os.environ.get("GITHUB_STEP_SUMMARY")):
        with open(path, "a") as summary:
            summary.write("| Target | Test | Result |\n| --- | --- | --- |\n")
            summary.writelines(f"| `{selector}` | `{name}` | {outcome} |\n" for selector, name, outcome in results)


def show(report):
    for kind, key in (("binary", "binaries"), ("test", "tests")):
        print(f"::group::Per-{kind} durations, slowest first")
        for entry in sorted(report[key], key=lambda entry: -entry["seconds"]):
            print(f"{entry['seconds']:10.3f}s  {entry['binary']}  {entry.get('test', '')}".rstrip())
        print("::endgroup::", flush=True)


def run_quick(metadata, kind):
    report, failed = test([(CAMPAIGN, quick(metadata, SLOW, kind), (), None)])
    show(report)
    return failed


def run(number, metadata, durations, rerun=False):
    shards = plan(metadata, SHARDS, SPLIT, SHARED)
    require(1 <= number <= len(shards), f"Shard {number} is not in 1..{len(shards)}")
    index = number - 1
    split = [f"--test={name}" for name in SPLIT]
    # Build the shard's targets together so Cargo compiles them in parallel.
    code, _ = execute([*CAMPAIGN, *shards[index], *split, "--locked", "--no-run"])
    require(code == 0, "The shard's targets failed to build")
    env = None
    if "--test=native_raft_daemon" in shards[index]:
        # Cargo builds the CLI for cellule's daemon test. The same test
        # in cellule-recovery-tests needs that path passed to its child processes.
        name = "cellule.exe" if os.name == "nt" else "cellule"
        cli = Path(metadata["target_directory"]) / "debug" / name
        require(cli.is_file(), f"The shard's operator CLI is missing: {cli}")
        env = dict(os.environ, CELLULE_RAFT_OPERATOR_CLI=str(cli))
    commands = [(CAMPAIGN, shards[index], (), env)]
    if number == PERF_SHARD:
        commands.append((PERF, PERF_TARGETS, (), None))
    for selector in split:
        code, listed = execute([*CAMPAIGN, selector, "--locked", "--", "--list", "--format", "terse"], capture=True)
        require(code == 0, f"{selector} failed to list its tests")
        names = [line.removesuffix(": test") for line in listed.splitlines() if line.endswith(": test")]
        share = shares(names, len(shards))[index]
        digest = hashlib.sha256("\n".join(sorted(names)).encode()).hexdigest()
        print(f"{selector}: {len(names)} listed tests, sha256 {digest}; shard {number} of {len(shards)} runs "
              f"{len(share)}", flush=True)
        # An empty filter list would run every test of the binary.
        if share:
            commands.append((CAMPAIGN, [selector], share, None))
    report, failed = test(commands, rerun)
    Path(durations).write_text(json.dumps(report, indent=1) + "\n")
    show(report)
    return failed


def metadata():
    return json.loads(subprocess.run(["cargo", "metadata", "--format-version", "1", "--no-deps", "--locked"],
                                     stdout=subprocess.PIPE, check=True, text=True).stdout)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("check", help="verify the assignment and print the shard numbers as JSON")
    fast = commands.add_parser("quick", help="build and test every target outside SLOW, as pull requests do")
    fast.add_argument("kind", nargs="?", choices=("unit", "integration"), help="run only this half of them")
    commands.add_parser("raft", help="print the numbers of the shards that hold the Raft suite as JSON")
    runner = commands.add_parser("run", help="build and test one shard")
    runner.add_argument("shard", type=int)
    runner.add_argument("--durations", required=True, help="write per-binary and per-test seconds here")
    runner.add_argument("--rerun-failed", action="store_true",
                        help="run each failed test once more; report one that then passes without failing")
    arguments = parser.parse_args()
    try:
        if arguments.command == "check":
            workspace = metadata()
            shards = plan(workspace, SHARDS, SPLIT, SHARED)
            require(1 <= PERF_SHARD <= len(shards), "PERF_SHARD is not a shard")
            print(json.dumps([str(number) for number in range(1, len(shards) + 1)]))
            for number, selectors in enumerate(shards, 1):
                print(f"shard {number}: {len(selectors)} selectors and a share of {', '.join(SPLIT)}",
                      file=sys.stderr)
            print(f"quick: {len(quick(workspace, SLOW))} selectors", file=sys.stderr)
            return 0
        if arguments.command == "quick":
            return int(run_quick(metadata(), arguments.kind))
        if arguments.command == "raft":
            print(json.dumps(raft(SHARDS)))
            return 0
        return int(run(arguments.shard, metadata(), arguments.durations, arguments.rerun_failed))
    except ShardError as error:
        print(f"native test shards: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
