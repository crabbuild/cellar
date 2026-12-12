#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Validate delivery contracts and print executor briefs; never execute their commands."""

import argparse
import hashlib
import importlib.util
import json
import math
from pathlib import Path
import re
import shlex
import subprocess
import sys
import tomllib
from urllib.parse import unquote, urlsplit

PACKAGE = Path(__file__).resolve().parent
ROOT = PACKAGE.parents[3]
PACKAGE_PATH = PACKAGE.relative_to(ROOT)
TASK_MANIFEST = (PACKAGE_PATH / "tasks.json").as_posix()
PROFILE_MANIFEST = (PACKAGE_PATH / "profiles.json").as_posix()
RELEASE_VALIDATION_FILES = [(PACKAGE_PATH / name).as_posix()
                            for name in ("baseline.json", "plan.py", "profiles.json")]
HOST_MANIFEST = "crates/cellar/Cargo.toml"
STATUSES = {"TODO", "IN_PROGRESS", "BLOCKED", "DONE"}
SHA256 = re.compile(r"[0-9a-f]{64}")
REVISION = re.compile(r"[0-9a-f]{40}")
CASE = re.compile(r"[a-z][a-z0-9_]*")
TASK_IDS = {f"CG-{number:02}" for number in range(1, 18)}
PRIMITIVE_DEPENDENCIES = {"CG-07", "CG-08", "CG-10", "CG-12", "CG-13", "CG-14"}
PRIMITIVE_CASES = {
    "primitives_capability_inventory_and_deployment_bounds",
    "primitives_storage_sql_kv_atomicity",
    "primitives_async_callbacks_commit_and_retry",
    "primitives_queue_leases_ack_retry_and_dead_letter",
    "primitives_event_stream_outbox_inbox_replay",
    "primitives_workflow_steps_waits_retries_and_cancel",
    "primitives_alarms_cron_occurrence_identity",
    "primitives_blob_filesystem_recovery_closure",
    "primitives_http_rpc_and_cross_cell_effects",
    "primitives_websocket_reconnect_and_stale_owner",
    "primitives_container_restart_and_fencing",
    "primitives_stateless_bindings_and_ephemeral_resources",
    "primitives_public_sdk_native_axum_cli_admin",
    "primitives_leader_loss_quorum_refusal_and_restart",
    "primitives_split_merge_placement_and_wakeup",
    "primitives_archive_outage_reclaim_and_recovery",
    "primitives_zero_quorum_fresh_incarnation",
    "primitives_cancellation_capacity_and_joined_shutdown",
    "primitives_feature_modes_and_cutover",
    "primitives_complete_coverage_evidence",
    "primitives_activation_storage_backend_bridge",
    "primitives_async_nested_transactions_and_output_gates",
    "primitives_external_execution_fence_and_reconciliation",
    "primitives_due_work_recovery_without_requests",
    "primitives_payload_reference_publication_and_gc",
    "primitives_sql_sessions_kv_ttl_and_revision_conditions",
    "primitives_filesystem_descriptors_transactions_and_gc",
    "primitives_receipt_retention_pruning_and_recreation",
    "primitives_schema_definition_and_deployment_changes",
    "primitives_clock_discontinuities_and_timer_generations",
    "primitives_coverage_manifest_and_rejection",
    "primitives_fleet_bucket_regression_and_no_fallback",
}
RELEASE_CASES = {
    "no_legacy_per_cell_consensus_path",
    "public_group_operations_end_to_end",
    "release_all_modes_and_shutdown",
    "release_evidence_single_source",
}
PRIMITIVE_INTEGRATION_SCOPE = {
    "crates/cellar/runtime/", "crates/cellar/storage/", "crates/cellar/node/",
    "crates/cellar/execution/", "crates/cellar-logic/", "crates/cellar-native/",
    "crates/cellar-ltx/", "crates/cellar-python/", "crates/cellar-javascript/",
}
PRIMITIVE_CONTRACT_OUTPUTS = {
    "docs/design/multi-raft/cell-groups/primitive-inventory.json",
    "docs/design/multi-raft/cell-groups/primitive-coverage-requirements.json",
    "docs/design/multi-raft/cell-groups/primitive-coverage.schema.json",
    "tools/multi-raft/primitive_coverage.py",
    "tools/multi-raft/test_primitive_coverage.py",
}
PRIMITIVE_CONTRACT_FILES = sorted(path for path in PRIMITIVE_CONTRACT_OUTPUTS if path.endswith(".json"))
INVARIANTS = {f"I{number:02}" for number in range(1, 15)}
PROFILE_IDS = {"idle_density", "mixed_quorum", "mixed_s3", "hot_cold", "split_merge",
               "hibernate_wake", "rustfs_disaster", "independent_domain_loss", "soak_24h"}
# Include examples, vendored crates, build scripts and future inputs by default.
# Plan bookkeeping may advance without changing the qualified executable.
RUNTIME_PATHS = [".", ":(exclude)plans/**", ":(exclude)docs/design/**"]
SAFETY_METRICS = {"lost_acknowledged_effects", "duplicate_mutations", "stale_strong_reads",
                  "double_writers", "unexpected_errors", "unjoined_owners",
                  "old_token_acceptances", "old_host_restart_acceptances",
                  "restored_receipt_callbacks", "missed_due_effects", "writes_without_quorum"}


class PlanError(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise PlanError(message)


def nonempty(value):
    return isinstance(value, str) and bool(value.strip())


def parse_json(content):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            require(key not in result, f"Duplicate JSON key: {key}")
            result[key] = value
        return result

    def constant(value):
        raise PlanError(f"Non-finite JSON value: {value}")

    return json.loads(content, object_pairs_hook=unique, parse_constant=constant)


def read_json(path):
    return parse_json(path.read_bytes())


def within(root, name):
    require(nonempty(name) and not Path(name).is_absolute(), f"Not a relative path: {name}")
    path = (root / name).resolve()
    require(path.is_relative_to(root.resolve()), f"Path escapes repository: {name}")
    return path


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def artifact(root, item):
    require(isinstance(item, dict), "Artifact must be an object")
    path = within(root, item.get("path"))
    require(path.is_file() and path.stat().st_size > 0, f"Missing/empty artifact: {path}")
    require(isinstance(item.get("sha256"), str) and SHA256.fullmatch(item["sha256"]),
            f"Invalid artifact digest: {path}")
    require(digest(path) == item["sha256"], f"Artifact hash mismatch: {path}")
    return path


def git_bytes(root, revision, path):
    require(isinstance(revision, str) and REVISION.fullmatch(revision), "Invalid source revision")
    within(root, path)
    result = subprocess.run(["git", "show", f"{revision}:{path}"], cwd=root,
                            capture_output=True, check=False)
    require(result.returncode == 0, f"Source absent at {revision}: {path}")
    return result.stdout


def ordered(tasks):
    by_id = {task["id"]: task for task in tasks}
    require(len(by_id) == len(tasks), "Duplicate task ID")
    visiting, visited, result = set(), set(), []

    def visit(tid):
        require(tid in by_id, f"Unknown dependency: {tid}")
        require(tid not in visiting, f"Dependency cycle: {tid}")
        if tid in visited:
            return
        visiting.add(tid)
        for dep in by_id[tid]["depends_on"]:
            visit(dep)
        visiting.remove(tid)
        visited.add(tid)
        result.append(tid)

    for tid in by_id:
        visit(tid)
    return result


def cargo(toolchain, *args):
    return ["cargo", f"+{toolchain}", *args]


def read_host_package(content):
    name = tomllib.loads(content.decode())["package"]["name"]
    require(nonempty(name), "Missing host Cargo package at evidence source")
    return name


DISASTER_STORES = {
    "managed_disaster_blocks_old_lifecycle": ("managed-disaster-cancel-import", "managed-disaster-old-lifecycle"),
    "fence_all_possible_old_writers": ("fence-old-writers-resume", "fence-old-writers-topology"),
    "all_disks_deleted_restore_all_cells": ("all-disks-deleted",),
    "transition_disaster_selects_complete_closure": ("formal-parent-cuts", "formal-child-tails"),
    "disaster_retry_and_old_token_refusal": ("formal-seeded-retries",),
    "disaster_outbox_ambiguity_refuses": ("formal-outbox",),
}
PROFILE_CASES = {
    "rustfs_zero_quorum_transition_matrix": {"rustfs_disaster"},
    "load_and_wake_profiles_complete": {"idle_density", "mixed_quorum", "mixed_s3", "hot_cold",
                                        "split_merge", "hibernate_wake"},
    "soak_and_domain_loss_history": {"soak_24h", "independent_domain_loss"},
}
CRASH_CASE = "all_new_durable_crash_cuts"
HISTORY_CASE = "history_oracle_rejects_cross_cell_loss"
RECLAIM_CASE = "rustfs_reclaim_and_transition_recovery"
COVERAGE_CASE = "primitives_complete_coverage_evidence"
FAULT_CASES = set(PROFILE_CASES) | {CRASH_CASE, HISTORY_CASE, RECLAIM_CASE}
CRASH_CUTS = {"image-sync", "manifest-sync", "marker-commit", "enrollment", "snapshot-install",
              "archive-publication", "reclaim", "seal-authorization", "parent-seal", "child-seed",
              "root-publication", "activation", "retirement", "park", "wake-generation-closure"}


def exact_arguments(task, name):
    args = [name, "--exact", "--test-threads=1"]
    if task["id"] == "CG-15" or name == COVERAGE_CASE:
        # External cases are explicitly invoked, never credited as ignored.
        args.append("--ignored")
    if task["id"] in ("CG-13", "CG-15") or name == COVERAGE_CASE:
        args.append("--show-output")
    return args


def check_stores(output, name):
    expected = sorted(f"CG-13 RustFS {label} {mode}" for label in DISASTER_STORES[name]
                      for mode in ("materialized", "extents"))
    require(sorted(line for line in output.splitlines() if line.startswith("CG-13 RustFS ")) == expected,
            f"Missing or duplicate RustFS store observations for {name}")


def test_command(task, toolchain, host_package):
    return cargo(toolchain, "test", "-p", host_package, "--test", task["test_target"], "--locked", "--")


def task_commands(task, toolchain, host_package):
    test = test_command(task, toolchain, host_package)
    commands = [cargo(toolchain, "check", "-p", host_package, "-p", "cellar-logic", "--all-targets", "--locked"),
                test + ["--list"]]
    commands.extend(test + exact_arguments(task, case["name"]) for case in task["test_cases"])
    commands.extend([cargo(toolchain, "format", "--check"), cargo(toolchain, "check-layout"),
                     cargo(toolchain, "clippy", "-p", host_package, "-p", "cellar-logic", "--all-targets",
                           "--locked", "--", "-D", "warnings")])
    if task["id"] == "CG-01":
        commands.append(cargo(toolchain, "test", "-p", "cellar-logic", "--lib", "--locked"))
    if task["id"] == "CG-14":
        commands.append(["python3", "-m", "unittest", "discover", "-s", "tools/perf", "-p", "test_cell_groups.py"])
    if task["id"] == "CG-17":
        commands.extend([
            ["python3", "tools/multi-raft/primitive_coverage.py", "check-catalog"],
            ["python3", "tools/multi-raft/primitive_coverage.py", "audit-exports"],
            ["python3", "-m", "unittest", "discover", "-s", "tools/multi-raft", "-p", "test_primitive_coverage.py"],
        ])
    return commands


def release_commands(toolchain, package):
    return [cargo(toolchain, "format", "--check"), cargo(toolchain, "check-layout"),
            ["python3", "tools/native_test_shards.py", "check"],
            ["python3", "-m", "unittest", "discover", "-s", PACKAGE_PATH.as_posix(), "-p", "test_plan.py"],
            ["python3", "tools/check_native_dependencies.py"], ["python3", "tools/docs/check.py"],
            cargo(toolchain, "check", "-p", package, "-p", "cellar-python", "--no-default-features", "--lib", "--locked"),
            cargo(toolchain, "test", "-p", package, "--no-default-features", "--test", "native_cell_groups_public",
                  "--locked", "--", "feature_off_fleet_contract_unchanged", "--exact", "--test-threads=1"),
            cargo(toolchain, "test", "-p", package, "--test", "native_cli", "--locked", "--", "--test-threads=1"),
            cargo(toolchain, "test", "-p", "cellar-admin", "--test", "console", "--locked", "--", "--test-threads=1"),
            cargo(toolchain, "test", "-p", "cellar-axum", "--no-default-features", "--locked"),
            cargo(toolchain, "check", "--workspace", "--all-targets", "--all-features", "--locked"),
            cargo(toolchain, "test", "--workspace", "--all-features", "--lib", "--tests", "--locked", "--", "--test-threads=1"),
            cargo(toolchain, "test", "--workspace", "--all-features", "--doc", "--locked"),
            cargo(toolchain, "clippy", "--workspace", "--all-targets", "--all-features", "--locked", "--", "-D", "warnings"),
            ["python3", "-m", "unittest", "discover", "-s", "tools/perf", "-p", "test_*.py"]]


def commands_for(task, manifest, host_package):
    tasks = manifest["tasks"] if task["id"] == "CG-16" else [task]
    commands = [command for item in tasks for command in task_commands(item, manifest["toolchain"], host_package)]
    if task["id"] == "CG-16":
        commands.extend(release_commands(manifest["toolchain"], host_package))
    return [list(command) for command in dict.fromkeys(tuple(command) for command in commands)]


def validate_contract(manifest, baseline, profiles, root):
    require(manifest.get("format") == baseline.get("format") == profiles.get("format") == 1, "Wrong format")
    require(REVISION.fullmatch(manifest.get("planned_at", "")), "Missing planned-at revision")
    require(REVISION.fullmatch(baseline.get("source_revision", "")), "Missing reviewed source revision")
    require(nonempty(baseline.get("review_note")), "Missing baseline review note")
    require(manifest.get("toolchain") == "1.98.1", "Review CI/toolchain contract before changing it")
    require(set(manifest.get("invariants", [])) == INVARIANTS, "Incomplete invariant inventory")
    anchors = baseline.get("anchors", {})
    require(isinstance(anchors, dict) and anchors, "Missing source anchors")
    for name, anchor in anchors.items():
        require(within(root, anchor.get("path")).is_file(), f"Missing source anchor: {name}")
        require(SHA256.fullmatch(anchor.get("sha256", "")), f"Invalid anchor digest: {name}")
        require(type(anchor.get("line")) is int and anchor["line"] > 0 and nonempty(anchor.get("excerpt")),
                f"Missing source excerpt: {name}")
    tasks = manifest.get("tasks", [])
    require(isinstance(tasks, list) and tasks, "Missing tasks")
    require({task.get("id") for task in tasks} == TASK_IDS, "Incomplete task inventory")
    covered, names, producers = set(), set(), {}
    for task in tasks:
        tid = task["id"]
        require(task.get("status") in STATUSES, f"Unknown task status: {tid}")
        for field in ("title", "priority", "effort", "risk", "capability"):
            require(nonempty(task.get(field)), f"{tid}: missing {field}")
        for field in ("depends_on", "anchors", "scope", "creates", "steps", "test_cases", "invariants",
                      "evidence", "stop_conditions", "out_of_scope"):
            require(isinstance(task.get(field), list), f"{tid}: {field} must be a list")
        require(len(set(task["depends_on"])) == len(task["depends_on"]), f"{tid}: duplicate dependency")
        require(task["anchors"] and set(task["anchors"]) <= set(anchors), f"{tid}: unknown source anchor")
        for path in task["scope"]:
            require(within(root, path).exists(), f"{tid}: missing source scope: {path}")
        require(task["scope"] and task["stop_conditions"] and task["out_of_scope"], f"{tid}: incomplete scope")
        require(CASE.fullmatch(task.get("test_target", "")), f"{tid}: invalid test target")
        require(f'crates/cellar/tests/{task["test_target"]}.rs' in task["creates"], f"{tid}: missing target output")
        for path in task["creates"]:
            within(root, path)
            require(path not in producers, f"Duplicate output: {path}")
            require(path not in {a["path"] for a in anchors.values()}, f"Output collides with baseline: {path}")
            producers[path] = tid
        local_names, local_invariants = set(), set()
        for case in task["test_cases"]:
            require(CASE.fullmatch(case.get("name", "")), f"{tid}: invalid case")
            require(case["name"] not in names, f'Duplicate test: {case["name"]}')
            require(nonempty(case.get("oracle")), f"{tid}: empty oracle")
            require(case.get("invariants") and set(case["invariants"]) <= INVARIANTS, f"{tid}: invalid invariant")
            names.add(case["name"])
            local_names.add(case["name"])
            local_invariants.update(case["invariants"])
        require(local_names and local_invariants == set(task["invariants"]), f"{tid}: invariant coverage differs")
        step_cases = set()
        for step in task["steps"]:
            require(nonempty(step.get("action")) and step.get("tests"), f"{tid}: empty step")
            require(set(step["tests"]) <= local_names, f"{tid}: unknown step test")
            step_cases.update(step["tests"])
        require(step_cases == local_names, f"{tid}: cases missing from steps")
        covered.update(local_invariants)
    require(covered == INVARIANTS, "Missing invariant coverage")
    order = ordered(tasks)
    by_id = {task["id"]: task for task in tasks}
    primitives = by_id["CG-17"]
    require(PRIMITIVE_DEPENDENCIES <= set(primitives["depends_on"]),
            "CG-17: primitive compatibility requires public, effect, transition, wake, recovery and harness dependencies")
    require(primitives["capability"] == "primitives"
            and primitives["test_target"] == "native_cell_groups_primitives",
            "CG-17: missing public primitive qualification target")
    require(PRIMITIVE_CASES <= {case["name"] for case in primitives["test_cases"]},
            "CG-17: incomplete required primitive compatibility cases")
    require(PRIMITIVE_INTEGRATION_SCOPE <= set(primitives["scope"]),
            "CG-17: missing primitive integration scope")
    require(PRIMITIVE_CONTRACT_OUTPUTS <= set(primitives["creates"]),
            "CG-17: missing primitive inventory/validator outputs")
    for tid in ("CG-15", "CG-16"):
        require("CG-17" in by_id[tid]["depends_on"],
                f"{tid}: full primitive compatibility must gate qualification and cutover")
    for tid, expected_names in (("CG-13", DISASTER_STORES.keys()), ("CG-15", FAULT_CASES)):
        require({case["name"] for case in by_id[tid]["test_cases"]} == expected_names,
                f"{tid}: incomplete recovery or fault cases")
    require(set.union(*PROFILE_CASES.values()) == PROFILE_IDS, "Unassigned campaign profile")
    release = by_id["CG-16"]
    require("CG-15" in release["depends_on"], "CG-16: CG-15 must gate release qualification")
    require(release["capability"] == "release" and release["test_target"] == "native_cell_groups_release"
            and RELEASE_CASES <= {case["name"] for case in release["test_cases"]},
            "CG-16: incomplete required release qualification cases")
    for task in tasks:
        if task["id"] == "CG-16":
            require(len(task["evidence"]) <= 1, "CG-16 needs one unambiguous combined release record")
        if task["status"] == "DONE":
            require(all(by_id[d]["status"] == "DONE" for d in task["depends_on"]), f'{task["id"]}: DONE before dependency')
            require(task["evidence"], f'{task["id"]}: DONE without evidence')
    profile_ids = set()
    require(profiles.get("profiles"), "Missing qualification profiles")
    for profile in profiles["profiles"]:
        pid = profile.get("id")
        require(isinstance(pid, str) and CASE.fullmatch(pid) and pid not in profile_ids, "Invalid/duplicate profile")
        profile_ids.add(pid)
        require(profile.get("required") is True, f"{pid}: required gate was disabled")
        require(profile.get("topology") in {"local_containers", "independent_hosts"}, f"{pid}: invalid topology")
        require(profile.get("checks"), f"{pid}: empty profile checks")
        for field in ("cells", "nodes", "voters", "duration_seconds", "repetitions"):
            require(type(profile.get(field)) is int and profile[field] > 0, f"{pid}: invalid {field}")
        require(profile.get("occupancies") and all(type(v) is int and v > 0 for v in profile["occupancies"]),
                f"{pid}: invalid occupancy matrix")
        require(set(profile.get("image_modes", [])) == {"materialized", "extents"}, f"{pid}: image mode missing")
        require(profile.get("gate_occupancies") and set(profile["gate_occupancies"]) <= set(profile["occupancies"]),
                f"{pid}: invalid gated cohorts")
        require(type(profile.get("historical_control")) is bool, f"{pid}: missing control contract")
        if profile["historical_control"]:
            require(REVISION.fullmatch(profile.get("historical_revision", "")), f"{pid}: missing historical pin")
        for name, ratio in profile.get("ratios", {}).items():
            require(name in profile["checks"] and nonempty(ratio.get("numerator")) and nonempty(ratio.get("denominator")),
                    f"{pid}: invalid ratio contract")
            require("control_occupancy" not in ratio or ratio["control_occupancy"] in profile["occupancies"],
                    f"{pid}: missing ratio control")
        for name, bounds in profile["checks"].items():
            require(bounds and set(bounds) <= {"eq", "min", "max"}, f"{pid}: invalid metric bound {name}")
            require(all(type(v) in (int, float) and math.isfinite(v) for v in bounds.values()), f"{pid}: nonfinite bound")
    require(profile_ids == PROFILE_IDS, "Required qualification profile inventory changed")
    require(any(p["required"] and p["topology"] == "independent_hosts" for p in profiles["profiles"]),
            "Release requires independent-domain qualification")
    return {"tasks": len(tasks), "required_cases": len(names), "invariants": len(covered),
            "profiles": len(profile_ids), "order": order}


def metric(value, name):
    require(type(value) in (int, float) and math.isfinite(value) and value >= 0, f"Missing/invalid metric: {name}")
    return value


def check_disaster_ledgers(root, index_path, profile):
    """Retain every scenario's bytes, not only a digest of the ledger index."""
    index = read_json(index_path)
    require(isinstance(index, dict) and type(index.get("format")) is int and index["format"] == 1
            and nonempty(index.get("run_id")) and isinstance(index.get("ledgers"), list),
            "Invalid disaster ledger index")
    expected = {(ordinal, f"{namespace}-{cut}")
                for ordinal in range(profile["repetitions"] * len(profile["image_modes"]))
                for namespace in ("managed", "unmanaged")
                for cut in ("reclaimed", "unpublished", "published")}
    for item in index["ledgers"]:
        require(isinstance(item, dict) and type(item.get("cohort")) is int and nonempty(item.get("scenario")),
                "Invalid disaster ledger identity")
        key = item["cohort"], item["scenario"]
        require(key in expected, "Unknown or duplicate disaster ledger")
        expected.remove(key)
        name = f"cohort-{key[0]:03}-{key[1]}.jsonl"
        require(artifact(root, item) == index_path.parent / "ledgers" / name,
                "Disaster ledger path differs from its cohort and scenario")
    require(not expected, "Incomplete disaster ledger matrix")


def check_managed_docker_witness(root, topology_path, topology, profile):
    scenario_names = ("managed-reclaimed", "managed-unpublished", "managed-published")
    expected = {f"cohort-{ordinal:03}/scenario-{name}"
                for ordinal in range(profile["repetitions"] * len(profile["image_modes"]))
                for name in scenario_names}
    deployments = topology.get("managed_deployments")
    require(isinstance(deployments, list), "Missing managed Docker deployments")
    slots = {(generation, slot) for generation in (0, 1) for slot in range(profile["nodes"])}
    for deployment in deployments:
        directory = deployment.get("directory") if isinstance(deployment, dict) else None
        require(isinstance(directory, str) and directory in expected, "Unknown/duplicate managed Docker deployment")
        expected.remove(directory)
        base = topology_path.parent / "managed-topology" / directory
        files = {}
        observations = deployment.get("observations")
        require(isinstance(observations, list), "Missing managed Docker observations")
        for item in observations:
            path = artifact(root, item)
            require(path.parent == base and item["path"] == path.relative_to(root.resolve()).as_posix()
                    and path.name not in files, "Misplaced/duplicate managed Docker observation")
            files[path.name] = item["sha256"]
        require("managed-docker.json" in files, "Missing managed Docker placement")
        require("managed-launcher.json" in files, "Missing managed launcher journal")
        placement = read_json(base / "managed-docker.json")
        require(isinstance(placement, dict) and placement.get("format") == 1
                and isinstance(placement.get("voters"), dict), "Invalid managed Docker placement")
        journal = read_json(base / "managed-launcher.json")
        require(isinstance(journal, dict) and type(journal.get("format")) is int and journal["format"] == 1
                and journal.get("run_id") == placement.get("owner") and journal.get("revoked") == [0]
                and type(journal["revoked"][0]) is int
                and isinstance(journal.get("nodes"), list), "Invalid managed launcher journal")
        launched = {}
        for node in journal["nodes"]:
            require(isinstance(node, dict) and isinstance(node.get("container_id"), str)
                    and SHA256.fullmatch(node["container_id"]) and node["container_id"] not in launched,
                    "Invalid durable launch inventory")
            launched[node["container_id"]] = node
        require(set(launched) == set(placement["voters"]), "Durable launch inventory differs from placement")
        missing_slots, capacities = slots.copy(), set()
        for container, voter in placement["voters"].items():
            require(SHA256.fullmatch(container) and isinstance(voter, dict), "Invalid managed Docker voter")
            generation, slot = voter.get("generation"), voter.get("slot")
            require(type(generation) is int and type(slot) is int and (generation, slot) in missing_slots,
                    "Invalid/duplicate managed Docker voter slot")
            missing_slots.remove((generation, slot))
            require(type(launched[container].get("generation")) is int
                    and all(launched[container].get(key) == voter.get(key) for key in ("generation", "name", "volume")),
                    "Durable launch row differs from placement")
            references = voter.get("capacity")
            require(isinstance(references, list) and len(references) >= 1 + generation,
                    "Missing managed Docker boot capacities")
            for name in references:
                require(isinstance(name, str) and re.fullmatch(r"capacity-[0-9a-f]{64}\.json", name)
                        and name not in capacities and files.get(name) == name[9:-5],
                        "Missing/duplicate managed Docker boot capacity")
                capacities.add(name)
        require(not missing_slots and set(files) == capacities | {"managed-docker.json", "managed-launcher.json"},
                "Incomplete managed Docker placement inventory")
    require(not expected, "Incomplete managed Docker deployment matrix")


def check_profile(report, profile, profile_digest, revision, root, executable):
    require(report.get("format") == 1 and report.get("profile_id") == profile["id"], "Wrong profile identity")
    require(report.get("source_revision") == revision, "Profile source differs from release source")
    require(report.get("profiles_sha256") == profile_digest, "Profile configuration changed")
    require(report.get("executable_sha256") == executable and SHA256.fullmatch(executable), "Profile executable differs")
    require(nonempty(report.get("environment")), "Missing actual profile environment")
    require(report.get("topology") == profile["topology"], "Profile topology differs")
    metrics = report.get("metrics", {})
    for name, bounds in profile["checks"].items():
        value = metrics.get(name)
        metric(value, name)
        for op, bound in bounds.items():
            passed = value == bound if op == "eq" else value >= bound if op == "min" else value <= bound
            require(passed, f'{profile["id"]}: {name}={value} violates {op} {bound}')
    artifacts = report.get("artifacts", {})
    for role in ("ledger", "measurements", "topology", "fault_schedule", "verification"):
        require(role in artifacts, f"Missing profile artifact: {role}")
        path = artifact(root, artifacts[role])
        if role == "ledger" and profile["id"] == "rustfs_disaster":
            check_disaster_ledgers(root, path, profile)
        if role == "topology" and profile["id"] == "rustfs_disaster":
            check_managed_docker_witness(root, path, read_json(path), profile)
    measured = read_json(artifact(root, artifacts["measurements"]))
    require(measured.get("metrics") == metrics, "Summary differs from retained measurements")
    expected = {("replacement", o, mode, rep) for o in profile["occupancies"]
                for mode in profile["image_modes"] for rep in range(1, profile["repetitions"] + 1)}
    if profile["historical_control"]:
        expected.update(("historical", 1, mode, rep) for mode in profile["image_modes"]
                        for rep in range(1, profile["repetitions"] + 1))
    rows = {}
    for row in measured.get("cohorts", []):
        require(isinstance(row, dict) and type(row.get("occupancy")) is int and type(row.get("repetition")) is int
                and nonempty(row.get("variant")) and nonempty(row.get("image_mode")), "Invalid cohort identity")
        key = (row.get("variant"), row.get("occupancy"), row.get("image_mode"), row.get("repetition"))
        require(key in expected and key not in rows, "Unknown/duplicate measured cohort")
        source = revision if key[0] == "replacement" else profile["historical_revision"]
        require(row.get("source_revision") == source, "Cohort source mismatch")
        require(SHA256.fullmatch(row.get("executable_sha256", "")), "Missing cohort executable")
        if key[0] == "replacement":
            require(row["executable_sha256"] == executable, "Cohort executable differs")
        for name in ("cells", "nodes", "voters", "offered_requests_per_second"):
            require(type(row.get(name)) is int and row[name] == profile[name], f"Measured cohort changed {name}")
        require(metric(row.get("measured_seconds"), "measured_seconds") >= profile["duration_seconds"], "Cohort too short")
        require(row.get("ledger_sha256") == artifacts["ledger"]["sha256"], "Cohort ledger not bound")
        require(isinstance(row.get("metrics"), dict), "Missing cohort metrics")
        rows[key] = row
    require(set(rows) == expected, "Required cohort matrix incomplete")
    candidates = [(key, row) for key, row in rows.items() if key[0] == "replacement" and key[1] in profile["gate_occupancies"]]
    for key, row in candidates:
        values = row["metrics"]
        for name, ratio in profile.get("ratios", {}).items():
            control = rows[("replacement", ratio["control_occupancy"], key[2], key[3])] if "control_occupancy" in ratio else row
            numerator = metric(values.get(ratio["numerator"]), ratio["numerator"])
            denominator = metric(control["metrics"].get(ratio["denominator"]), ratio["denominator"])
            require(denominator > 0, "Ratio control denominator is zero")
            require(math.isclose(metric(values.get(name), name), numerator / denominator, rel_tol=1e-9), "Ratio is not derived from matched control")
    for name, bounds in profile["checks"].items():
        selected = list(rows.items()) if name in SAFETY_METRICS else candidates
        values = [metric(row["metrics"].get(name), name) for _, row in selected]
        for op, bound in bounds.items():
            aggregate = max(values) if op == "max" else min(values) if op == "min" else bound
            require(metrics[name] == aggregate, f"Metric does not retain worst cohort: {name}")
            if op == "eq":
                require(all(value == bound for value in values), f"Cohort equality gate failed: {name}")
    topology = read_json(artifact(root, artifacts["topology"]))
    require(topology.get("kind") == profile["topology"], "Actual topology mismatch")
    nodes = topology.get("nodes", [])
    require(isinstance(nodes, list) and len(nodes) == profile["nodes"]
            and all(isinstance(node, dict) and nonempty(node.get("id")) for node in nodes)
            and len({n["id"] for n in nodes}) == len(nodes), "Incomplete topology inventory")
    topology_summary = {"kind": topology["kind"], "nodes": len(nodes)}
    if profile["topology"] == "independent_hosts":
        require(all(nonempty(node.get(key)) for node in nodes for key in ("physical_host", "failure_domain")),
                "Missing independent host or failure domain identity")
        hosts = len({n["physical_host"] for n in nodes})
        domains = len({n["failure_domain"] for n in nodes})
        require(hosts == len(nodes), "Containers do not prove independent hosts")
        require(domains >= profile["voters"], "Independent failure domains missing")
        topology_summary.update(physical_hosts=hosts, failure_domains=domains)
    verified = read_json(artifact(root, artifacts["verification"]))
    require(verified.get("source_revision") == revision and verified.get("complete") is True, "History verification incomplete")
    for role in ("topology", "fault_schedule"):
        require(verified.get(f"{role}_sha256") == artifacts[role]["sha256"],
                f"History verification used another {role}")
    require(verified.get("ledger_sha256") == artifacts["ledger"]["sha256"], "History verification used another ledger")
    require(verified.get("measurements_sha256") == artifacts["measurements"]["sha256"], "History verification used another measurement set")
    return {
        "topology": topology_summary,
        "cells": profile["cells"],
        "voters": profile["voters"],
        "occupancies": profile["occupancies"],
        "gated_occupancies": profile["gate_occupancies"],
        "image_modes": profile["image_modes"],
        "offered_requests_per_second": profile["offered_requests_per_second"],
        "minimum_candidate_duration_seconds": min(row["measured_seconds"] for _, row in candidates),
        "candidate_repetitions": profile["repetitions"],
        "metrics": {name: metrics[name] for name in profile["checks"]},
        "artifact_sha256": {role: artifacts[role]["sha256"]
                            for role in ("ledger", "measurements", "topology", "fault_schedule", "verification")},
    }


def check_primitive_evidence(record, manifest, root):
    report = record.get("primitive_coverage")
    require(isinstance(report, dict), "Missing primitive coverage report")
    test_sha = (record.get("executable_sha256") if record["task_id"] == "CG-17"
                else record.get("primitive_test_executable_sha256"))
    require(isinstance(test_sha, str) and SHA256.fullmatch(test_sha), "Missing primitive test executable digest")
    revision = record["source_revision"]
    contracts = {Path(path).name: git_bytes(root, revision, path) for path in PRIMITIVE_CONTRACT_FILES}
    spec = importlib.util.spec_from_file_location("primitive_coverage", ROOT / "tools/multi-raft/primitive_coverage.py")
    verifier = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(verifier)
    primitive = next(task for task in manifest["tasks"] if task["id"] == "CG-17")
    cases = {case["name"] for case in primitive["test_cases"]}
    try:
        summary = verifier.verify_report(root, report, contracts, cases, revision,
                                         record["source_inputs"], test_sha)
        if record["task_id"] == "CG-16":
            return release_capabilities(verifier, contracts, cases, summary)
        return summary
    except (ValueError, TypeError, KeyError, OSError) as error:
        raise PlanError(f"Primitive coverage refused: {error}") from error


def release_capabilities(verifier, contracts, cases, summary):
    # Derive capabilities from the verified frozen inventory. No private
    # ledger or artifact paths belong in the public matrix.
    inventory = verifier.load_contracts(contracts, cases)
    matrix = [
        {"id": identifier, "entry": entry["id"], "family": entry["family"], "scenario": scenario,
         "case": case, "configuration": configuration, "faults": sorted(faults)}
        for identifier, (entry, scenario, case, configuration, faults) in verifier.cells(inventory)
    ]
    require(len(matrix) == summary["covered_cells"] and len(inventory["entries"]) == summary["entries"],
            "Incomplete primitive release matrix")
    return {**summary, "matrix": matrix,
            "contracts_sha256": {name: hashlib.sha256(data).hexdigest() for name, data in contracts.items()}}


def check_exact_pass(output, name):
    # A second ignored or failing run cannot be hidden behind a passing line.
    selected = re.findall(r"^test (\S+) \.\.\. (ok|FAILED|ignored)(?: .*)?$", output, re.M)
    summaries = re.findall(r"^test result: (\w+)\. (\d+) passed; (\d+) failed; (\d+) ignored;", output, re.M)
    require(selected == [(name, "ok")], f"Case did not pass: {name}")
    require(summaries == [("ok", "1", "0", "0")], f"Not exactly one passing case: {name}")


def check_release_regressions(outputs, toolchain, package):
    # A successful Cargo exit can select no tests. Require executable
    # libtest output from every separate release test mode.
    for argv in release_commands(toolchain, package):
        if argv[0] != "cargo" or argv[2] != "test":
            continue
        output = outputs[tuple(argv)].read_text()
        if "--exact" in argv:
            check_exact_pass(output, argv[argv.index("--exact") - 1])
        summaries = re.findall(r"^test result: (ok|FAILED)\. (\d+) passed; (\d+) failed; ", output, re.M)
        require(summaries and any(int(passed) > 0 for _, passed, _ in summaries)
                and all(status == "ok" and failed == "0" for status, _, failed in summaries),
                f"Release regression did not pass tests: {shlex.join(argv)}")


def check_crash_cuts(record, root):
    """Check each owned child and its independent retained-disk recovery observation."""
    item = record.get("crash_cuts")
    campaign = read_json(artifact(root, item))
    revision = record["source_revision"]
    require(isinstance(campaign, dict) and campaign.get("source_revision") == revision,
            "Crash campaign source mismatch")
    require(isinstance(campaign.get("traces"), list), "Missing process cut traces")
    missing = {(mode, cut) for mode in ("materialized", "extents") for cut in CRASH_CUTS}
    launches = set()
    for trace in campaign["traces"]:
        row = read_json(artifact(root, trace))
        require(isinstance(row, dict) and nonempty(row.get("image_mode")) and nonempty(row.get("cut")),
                "Invalid process cut")
        key = (row.get("image_mode"), row.get("cut"))
        require(key in missing, "Duplicate or unknown process cut")
        missing.remove(key)
        require(row.get("source_revision") == revision, "Process cut source mismatch")
        executable = row.get("executable")
        artifact(root, executable)
        events = row.get("events")
        require(isinstance(events, list) and all(isinstance(e, dict) for e in events)
                and [e.get("kind") for e in events] == ["started", "held", "reaped", "reopened", "verified"],
                "Incomplete process cut sequence")
        start, held, reaped, reopened, verified = events
        launch = start.get("launch_id")
        require(nonempty(launch) and launch not in launches and start.get("executable_sha256") == executable["sha256"]
                and all(e.get("launch_id") == launch for e in (held, reaped))
                and held.get("cut") == key[1] and type(reaped.get("signal")) is int and reaped["signal"] == 9,
                "Missing owned process kill")
        launches.add(launch)
        require(nonempty(start.get("disk")) and reopened.get("disk") == start["disk"]
                and nonempty(reopened.get("launch_id")) and reopened["launch_id"] not in launches
                and verified.get("launch_id") == reopened["launch_id"]
                and reopened.get("executable_sha256") == executable["sha256"], "Wrong retained restart")
        launches.add(reopened["launch_id"])
        require(matches_digest(held.get("acknowledged_sha256"))
                and verified.get("replayed_sha256") == held["acknowledged_sha256"]
                and type(verified.get("duplicate_callbacks")) is int and verified["duplicate_callbacks"] == 0
                and verified.get("partial_admission") is False
                and verified.get("joined") is True, "Unsafe process cut recovery")
    require(not missing, f"Missing process cuts: {sorted(missing)}")
    return item["sha256"]


def matches_digest(value):
    return isinstance(value, str) and SHA256.fullmatch(value) is not None


def campaign_case(name, record):
    """Replay retained results before the enclosing task command log exists."""
    manifest, _, profiles, _ = load()
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    require(isinstance(record, dict) and record.get("format") == 1, "Invalid campaign record")
    require(record.get("source_revision") == revision, "Campaign source is not HEAD")
    require_release_inputs(ROOT, revision)
    require(record["task_id"] in ({"CG-17", "CG-16"} if name == COVERAGE_CASE else {"CG-15", "CG-16"}),
            "Wrong campaign task")
    if name == CRASH_CASE:
        check_crash_cuts(record, ROOT)
    elif name in (HISTORY_CASE, COVERAGE_CASE):
        check_primitive_evidence(record, manifest, ROOT)
    else:
        required = PROFILE_CASES[name]
        seen = set()
        by_id = {p["id"]: p for p in profiles["profiles"]}
        for item in record["profiles"]:
            report = read_json(artifact(ROOT, item))
            pid = report["profile_id"]
            require(pid in by_id and pid not in seen, "Unknown or duplicate profile")
            seen.add(pid)
            if pid in required:
                check_profile(report, by_id[pid], digest(ROOT / PROFILE_MANIFEST), revision,
                              ROOT, record["qualified_executable_sha256"])
        require(required <= seen, f"Missing campaign profiles: {sorted(required - seen)}")


def check_evidence(task, record, manifest, baseline, profiles, profile_digest, root):
    tid = task["id"]
    require(record.get("format") == 1 and record.get("task_id") == tid, "Wrong evidence task identity")
    revision = record.get("source_revision", "")
    require(REVISION.fullmatch(revision), "Missing evidence source revision")
    require(SHA256.fullmatch(record.get("executable_sha256", "")), "Missing evidence executable digest")
    # Historical records predate the native recorder. Recheck its retained
    # executable on every validation, including after moving an evidence set.
    if "retained_test_binary" in record:
        artifact(root, {"path": record["retained_test_binary"], "sha256": record["executable_sha256"]})
    if "retained_operator_cli" in record:
        artifact(root, record["retained_operator_cli"])
    require(nonempty(record.get("environment")) and nonempty(record.get("limitations")), "Missing evidence scope")
    cohort = manifest["tasks"] if tid == "CG-16" else [task]
    required_paths = {baseline["anchors"][a]["path"] for t in cohort for a in t["anchors"]}
    required_paths.update(f'crates/cellar/tests/{t["test_target"]}.rs' for t in cohort)
    inputs = record.get("source_inputs", [])
    require(isinstance(inputs, list) and inputs, "Missing source input inventory")
    paths = set()
    for item in inputs:
        path = item.get("path")
        require(path not in paths, "Duplicate source input")
        paths.add(path)
        content = git_bytes(root, revision, path)
        require(hashlib.sha256(content).hexdigest() == item.get("sha256"), f"Source hash mismatch: {path}")
    require(required_paths <= paths, f"Evidence omits source inputs: {sorted(required_paths - paths)}")
    # Evidence belongs to its tested revision. A later reviewed source baseline
    # must not make historical evidence depend on future edits, or stop requiring
    # earlier implementation inputs. Compare every record to the frozen plan base.
    changed = subprocess.check_output(["git", "diff", "--name-only", "--diff-filter=ACMRT", "-z",
                                       manifest["planned_at"], revision, "--", *RUNTIME_PATHS], cwd=root).decode().split("\0")
    require(set(changed) - {""} <= paths, "Evidence omits changed runtime inputs")
    outputs = {}
    for run in record.get("commands", []):
        require(type(run.get("exit_code")) is int and run["exit_code"] == 0, "Failed/unconfirmed evidence command")
        argv = run.get("argv")
        require(isinstance(argv, list) and all(nonempty(a) for a in argv), "Invalid recorded command")
        key = tuple(argv)
        require(key not in outputs, "Duplicate command evidence")
        path = artifact(root, {"path": run.get("output"), "sha256": run.get("sha256")})
        outputs[key] = path
    # Historical evidence uses the package selector from its source revision.
    host_package = read_host_package(git_bytes(root, revision, HOST_MANIFEST))
    expected = commands_for(task, manifest, host_package)
    require(all(tuple(command) in outputs for command in expected), "Missing required command evidence")
    for item in cohort:
        prefix = test_command(item, manifest["toolchain"], host_package)
        inventory = outputs[tuple(prefix + ["--list"])].read_text()
        for case in item["test_cases"]:
            name = case["name"]
            require(re.search(rf"^{re.escape(name)}: test$", inventory, re.M), f"Case absent from inventory: {name}")
            output = outputs[tuple(prefix + exact_arguments(item, name))].read_text()
            check_exact_pass(output, name)
            if item["id"] == "CG-13":
                check_stores(output, name)
    if tid == "CG-16":
        check_release_regressions(outputs, manifest["toolchain"], host_package)
    required_profiles = {p["id"] for p in profiles["profiles"] if p["required"]} if tid in {"CG-15", "CG-16"} else set()
    if tid == "CG-13":
        required_profiles.add("rustfs_disaster")
    profile_results = {}
    by_id = {p["id"]: p for p in profiles["profiles"]}
    for item in record.get("profiles", []):
        report = read_json(artifact(root, item))
        pid = report.get("profile_id")
        require(pid in by_id and pid not in profile_results, "Unknown/duplicate profile evidence")
        qualified = record.get("qualified_executable_sha256", "")
        require(SHA256.fullmatch(qualified), "Missing qualified deployment executable digest")
        profile = check_profile(report, by_id[pid], profile_digest, revision, root, qualified)
        profile_results[pid] = {"report_sha256": item["sha256"], **profile}
    missing = required_profiles - profile_results.keys()
    require(not missing, f"Missing required profile evidence: {sorted(missing)}")
    primitive = check_primitive_evidence(record, manifest, root) if tid in {"CG-17", "CG-15", "CG-16"} else None
    if tid in ("CG-15", "CG-16"):
        crash_digest = check_crash_cuts(record, root)
    if tid != "CG-16":
        return {"source_revision": revision}
    binaries = record.get("executables")
    require(isinstance(binaries, dict), "Missing retained release executables")
    for role, field in (("release_test", "executable_sha256"), ("deployment", "qualified_executable_sha256"),
                        ("primitive_test", "primitive_test_executable_sha256")):
        item = binaries.get(role)
        require(isinstance(item, dict) and item.get("sha256") == record[field],
                f"Release executable digest mismatch: {role}")
        artifact(root, item)
    return {
        "format": 1,
        "source_revision": revision,
        "limitations": record["limitations"],
        "crash_cuts_sha256": crash_digest,
        "test_executable_sha256": record["executable_sha256"],
        "qualified_executable_sha256": record["qualified_executable_sha256"],
        "profiles_sha256": profile_digest,
        "profiles": profile_results,
        "primitive_coverage": {
            "test_executable_sha256": record["primitive_test_executable_sha256"],
            "report_sha256": record["primitive_coverage"]["sha256"],
            **primitive,
        },
    }


def check_links(package, root):
    checked = 0
    for source in package.glob("*.md"):
        prose = re.sub(r"```.*?```", "", source.read_text(), flags=re.S)
        for raw in re.findall(r"!?\[[^\]]*\]\(([^)]+)\)", prose):
            url = urlsplit(raw.strip().strip("<>"))
            if url.scheme or url.netloc:
                continue
            target = (source.parent / unquote(url.path)).resolve() if url.path else source
            require(target.is_relative_to(root.resolve()) and target.exists(), f"Broken repository link: {source.name}: {raw}")
            if url.fragment and target.suffix == ".md":
                headings = re.findall(r"^#+\s+(.+)$", target.read_text(), re.M)
                ids = {re.sub(r"[^\w\- ]", "", h.lower().replace("`", "")).replace(" ", "-") for h in headings}
                require(unquote(url.fragment) in ids, f"Missing anchor: {raw}")
            checked += 1
    return checked


def index_text(manifest):
    tasks = manifest["tasks"]
    required = sum(len(task["test_cases"]) for task in tasks)
    done = [task for task in tasks if task["status"] == "DONE"]
    accepted = sum(len(task["test_cases"]) for task in done)
    lines = ["<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->", "",
             "# Implementation order", "",
             f"Purpose: Dependency order and status of the {len(tasks)} cell-group implementation tasks.", "",
             "Generated from `tasks.json`. Regenerate with `plan.py index` after status changes.",
             f"**{len(done)} of {len(tasks)} tasks are accepted**, covering **{accepted} of {required} required cases**.",
             "The acceptance count includes only DONE tasks. A task closes after its dependencies",
             "and complete source-pinned evidence pass. The [open case audit](remaining-work.md#open-case-audit)",
             "tracks individual passes and remaining gates for pending tasks.",
             "The full release requires a combined run on one source revision.",
             "CG-07 gates the default shared-group backend for new SQL namespaces.",
             "CG-17 requires full public primitive compatibility before CG-15 qualification and CG-16 cutover.", "",
             "Start with the [primitive delivery priorities](remaining-work.md#primitive-delivery-priority)",
             "for the next release gate and [progress](progress.md) for exact qualification results.", "",
             "Use `python3 docs/design/multi-raft/cell-groups/plan.py show CG-01` for a complete",
             "executor brief. Replace the ID to select another task. Commands are displayed,",
             "never executed by the plan runner. Read the [design](design.md),",
             "[protocols](protocols.md) and [qualification](qualification.md) first.", "",
             "| Task | Deliverable | Dependencies | Status | Required cases | Task acceptance |",
             "| --- | --- | --- | --- | ---: | --- |"]
    by_id = {task["id"]: task for task in tasks}
    for tid in ordered(tasks):
        task = by_id[tid]
        cases = len(task["test_cases"])
        acceptance = "Accepted" if task["status"] == "DONE" else "Pending"
        dependencies = ", ".join(task["depends_on"]) or "None"
        lines.append(f'| {tid} | {task["title"]} | {dependencies} | {task["status"]} | {cases} | {acceptance} |')
    lines.extend(["", "CG-01 through CG-08 establish the shared runtime and public cutover. CG-09 through",
                  "CG-13 add movement, adaptive scheduling, hibernation and complete managed recovery.",
                  "CG-08 adapts effects before CG-07 public cutover. CG-14 can proceed after CG-07;",
                  "CG-13 requires its real-infrastructure harness.",
                  "CG-17 completes public primitive adapters and their lifecycle matrix; implementation can",
                  "begin after CG-07/08, while acceptance requires its remaining lifecycle dependencies.",
                  "Its eight delivery packages start with inventory/evidence and the shared Storage/async",
                  "execution foundation. Ordinary Fleet/bucket modes remain supported; Raft cannot fall back to them.",
                  "CG-15 and CG-16 qualify the combined artifact. These milestones are not separate",
                  "production architectures. No full delivery claim precedes the final gate.", ""])
    return "\n".join(lines)


def brief(task, manifest, baseline, root):
    host_package = read_host_package((root / HOST_MANIFEST).read_bytes())
    lines = [f'# {task["id"]}: {task["title"]}', "", f'Planned at `{manifest["planned_at"]}`; reviewed source `{baseline["source_revision"]}`.',
             f'Status {task["status"]}; priority {task["priority"]}; effort {task["effort"]}; risk {task["risk"]}.',
             f'Dependencies: {", ".join(task["depends_on"]) or "none"}.', "",
             "Implement TiKV-style groups containing whole independent SQLite cells. One physical group owns",
             "consensus, placement, contiguous apply, checkpoint/archive and recovery; each cell retains",
             "identity, transactions, receipt dedupe, LTX and query version. Normal transfers preserve cell",
             "history; disaster recovery fences old writers and creates fresh incarnations. No cross-cell",
             "transactions, old-format migration or quorum bypass is allowed.", "",
             "Read this repository's AGENTS.md and docs/design/multi-raft/cell-groups/{design,protocols,qualification}.md.",
             "Use Rust 1.98.1, locked Cargo and a private writable workspace-volume CARGO_TARGET_DIR.",
             "Keep cellar-logic pure; use execution-domain I/O/timers, typed failures and joined owners.",
             "Use leaf.rs with sibling leaf_tests.rs or component/mod.rs. Markers remain 1 with fresh domains.",
             "Use native_raft_snapshot.rs/support/raft_cluster.rs real-image fixtures, not stub markers.",
             "Do not enable cellar_internal_tests without its external harness. Preserve licenses and secrets.", "",
             "## Drift and source context", "", "Run `python3 docs/design/multi-raft/cell-groups/plan.py preflight --task " + task["id"] + "`.",
             "Expected exit 0. A changed input requires review and a recorded successor baseline, not blind rehashing.", ""]
    for name in task["anchors"]:
        anchor = baseline["anchors"][name]
        lines.extend([f'`{anchor["path"]}:{anchor["line"]}` at the reviewed revision:', "", "```", anchor["excerpt"], "```", ""])
    lines.extend(["## Scope", "", "Edit only these owner paths/subtrees and the listed new outputs:", ""])
    lines.extend(f'- `{path}`' for path in task["scope"] + task["creates"])
    lines.extend(["", "Changes to callers outside this scope require a recorded scope update and matching regression tests.",
                  "Keep unrelated work. Use codex/ branches and the active PR; no merge is implied.", "", "Out of scope:", ""])
    lines.extend(f'- {item}' for item in task["out_of_scope"])
    lines.extend(["", "## Steps and verification", ""])
    target = root / f'crates/cellar/tests/{task["test_target"]}.rs'
    lines.append("Test target: " + ("present; inspect its real assertions." if target.is_file() else "PLANNED OUTPUT, currently absent. Create it; absence is not a pass."))
    prefix = test_command(task, manifest["toolchain"], host_package)
    for n, step in enumerate(task["steps"], 1):
        lines.extend(["", f'### Step {n}', "", step["action"], "", "After implementation, verify these exact cases (each must select and pass one test):", "", "```sh"])
        lines.extend(shlex.join(prefix + exact_arguments(task, name)) for name in step["tests"])
        lines.append("```")
    lines.extend(["", "## Required behavior", ""])
    for case in task["test_cases"]:
        lines.append(f'- `{case["name"]}` ({", ".join(case["invariants"])}): {case["oracle"]}')
    lines.extend(["", "## Complete command/evidence gate", "", "First check inventory contains every named case; no zero-test success is accepted.", "", "```sh"])
    lines.extend(shlex.join(command) for command in commands_for(task, manifest, host_package))
    lines.extend(["```", "", "Every command must exit 0 with retained hashed output at the exact source revision.",
                  "Record environment, limitations, executable/source hashes and required deployment profiles",
                  "using qualification.md. Set DONE only after evidence validation and dependency completion.",
                  "Regenerate implementation-plan.md with plan.py index. A plan-only result is not DONE.", "", "## Stop and reconcile", ""])
    lines.extend(f'- {item}' for item in task["stop_conditions"])
    lines.extend(["", "Review protocol changes at their owning boundary and update source anchors, tests and docs together.",
                  "Do not weaken a failed safety assertion or discard failed load runs. CG-16 reruns every capability",
                  "at one release source; earlier isolated passes do not qualify a later combined artifact.", ""])
    return "\n".join(lines)


def load(package=PACKAGE, root=ROOT):
    manifest, baseline, profiles = (read_json(package / name) for name in ("tasks.json", "baseline.json", "profiles.json"))
    stats = validate_contract(manifest, baseline, profiles, root)
    return manifest, baseline, profiles, stats


def preflight(baseline, root, names=None):
    for name, anchor in baseline["anchors"].items():
        if names is not None and name not in names:
            continue
        content = git_bytes(root, baseline["source_revision"], anchor["path"])
        require(hashlib.sha256(content).hexdigest() == anchor["sha256"], f"Baseline is not pinned to source: {name}")
        require(anchor["excerpt"] in content.decode(), f"Excerpt differs at source: {name}")
        lines = content.decode().splitlines()
        start = anchor["line"] - 1
        excerpt_lines = anchor["excerpt"].split("\n")
        require(lines[start:start + len(excerpt_lines)] == excerpt_lines,
                f"Excerpt line differs at source: {name}")
        require(digest(within(root, anchor["path"])) == anchor["sha256"], f"Source drift requires review: {anchor['path']}")


def require_release_inputs(root, revision):
    require(REVISION.fullmatch(revision), "Invalid qualified source revision")
    for inputs, paths in (("executable inputs", RUNTIME_PATHS),
                          ("primitive contracts", PRIMITIVE_CONTRACT_FILES),
                          ("release validation inputs", RELEASE_VALIDATION_FILES)):
        compared = subprocess.run(["git", "diff", "--quiet", revision, "HEAD", "--", *paths],
                                  cwd=root, capture_output=True, check=False)
        require(compared.returncode == 0, f"Current {inputs} differ from qualified source")
        changed = subprocess.check_output(["git", "status", "--porcelain", "--untracked-files=all", "--", *paths],
                                          cwd=root, text=True)
        require(not changed, f"Release {inputs} are dirty")


def task_contract(manifest):
    # The task manifest doubles as a progress ledger. Freeze everything
    # except the entries that record completion and evidence custody.
    tasks = [{key: value for key, value in task.items() if key not in {"status", "evidence"}}
             for task in manifest["tasks"]]
    return json.dumps({**manifest, "tasks": tasks}, sort_keys=True)


def release_envelope(root, manifest, stats, evidence):
    require(stats["done"] == len(manifest["tasks"]), "Release blocked: implementation tasks/evidence incomplete")
    require(evidence is not None, "Missing verified CG-16 evidence")
    revision = evidence["source_revision"]
    require_release_inputs(root, revision)
    frozen = parse_json(git_bytes(root, revision, TASK_MANIFEST))
    contract = task_contract(manifest)
    require(task_contract(frozen) == contract, "Current task contracts differ from qualified source")
    profile_digest = hashlib.sha256(git_bytes(root, revision, PROFILE_MANIFEST)).hexdigest()
    require(profile_digest == evidence["profiles_sha256"], "Current profile contracts differ from qualified source")
    return {**evidence, "task_contract_sha256": hashlib.sha256(contract.encode()).hexdigest(),
            "accepted_tasks": stats["done"], "accepted_cases": stats["required_cases"]}


def validate(package=PACKAGE, root=ROOT):
    manifest, baseline, profiles, stats = load(package, root)
    require((package / "implementation-plan.md").read_text() == index_text(manifest), "Implementation index is stale; regenerate with plan.py index")
    stats["local_links"] = check_links(package, root)
    profile_digest = digest(package / "profiles.json")
    release_evidence = None
    for task in manifest["tasks"]:
        for path in task["evidence"]:
            data = within(root, path).read_bytes()
            checked = check_evidence(task, parse_json(data), manifest, baseline, profiles, profile_digest, root)
            if task["id"] == "CG-16":
                release_evidence = {**checked, "task_record_sha256": hashlib.sha256(data).hexdigest()}
    stats["done"] = sum(t["status"] == "DONE" for t in manifest["tasks"])
    return manifest, baseline, profiles, stats, release_evidence


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("validate", "ready", "index"):
        sub.add_parser(name)
    sub.add_parser("release").add_argument("--json", action="store_true", help="emit the verified release envelope")
    sub.add_parser("show").add_argument("task")
    sub.add_parser("preflight").add_argument("--task")
    campaign = sub.add_parser("campaign-case")
    campaign.add_argument("case", choices=sorted((FAULT_CASES - {RECLAIM_CASE}) | {COVERAGE_CASE}))
    campaign.add_argument("record")
    args = parser.parse_args()
    if args.command == "campaign-case":
        campaign_case(args.case, read_json(within(ROOT, args.record)))
        print(f"Verified campaign case {args.case}")
        return 0
    if args.command == "index":
        manifest, _, _, _ = load()
        print(index_text(manifest), end="")
        return 0
    manifest, baseline, profiles, stats, evidence = validate()
    by_id = {task["id"]: task for task in manifest["tasks"]}
    if args.command == "validate":
        print(json.dumps(stats, indent=2))
    elif args.command == "preflight":
        require(not args.task or args.task in by_id, "Unknown task")
        preflight(baseline, ROOT, by_id[args.task]["anchors"] if args.task else None)
        print("Reviewed source hashes and excerpts match. Runtime tasks remain pending.")
    elif args.command == "show":
        require(args.task in by_id, "Unknown task")
        print(brief(by_id[args.task], manifest, baseline, ROOT))
    elif args.command == "ready":
        ready = [t["id"] for t in manifest["tasks"] if t["status"] == "TODO"
                 and all(by_id[d]["status"] == "DONE" for d in t["depends_on"])]
        print(json.dumps({"dependency_ready": ready, "done": stats["done"], "note": "Ready means eligible to implement, not implemented."}, indent=2))
    elif args.command == "release":
        envelope = release_envelope(ROOT, manifest, stats, evidence)
        if args.json:
            print(json.dumps(envelope, indent=2, sort_keys=True, allow_nan=False))
        else:
            revision = envelope["source_revision"]
            print(f"Release evidence verified for {revision}; only the recorded topology/load envelope is qualified.")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (PlanError, OSError, KeyError, TypeError, json.JSONDecodeError, tomllib.TOMLDecodeError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        sys.exit(1)
