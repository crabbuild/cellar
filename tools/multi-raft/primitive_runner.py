#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""CG-17 primitive runner: plan executions, run them on a platform, check every cell.

An execution runs one exact case once, on one fresh deployment, and covers every
cell of its plan. The runner owns the physical facts. It starts the voter
processes, hashes the executables and writes the plan and one context per cell
before the test starts. It then runs the exact case from the report root and
checks each cell with `primitive_coverage.check_run`. `assemble` writes the
format-1 report from the passing runs.

The Docker platform runs each voter in its own constrained container on a
Colima lab, and its runs are checked against the execution's Docker event
journal. The development platform runs the same drivers against unconstrained
native voters and a native RustFS server on loopback. It checks flow and
artifact shape only: its plans, contexts and observations say `development`,
which acceptance refuses, so a development run is never primitive evidence.
"""

import argparse
import hashlib
import io
import json
import os
from pathlib import Path
import posixpath
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import time

import primitive_coverage as coverage
from primitive_docker import (
    GUEST_FEATURES, LABEL, Colima, Docker, allocate_guest_run, preflight, read_python_package,
    read_v8_package, stage_image,
)
from primitive_lab import Development, RunnerError, redact, require, write_json

ROOT = coverage.ROOT

TEST = "native_cell_groups_primitives"
KV_PUBLIC_PROBE = "primitive_kv_public_binding_probe"
KV_LEASE_EXPIRY_PROBE = "primitive_kv_lease_expiry_probe"
CASE12_RETRY_OPTION = "case12-retry"
CASE12_RETRY_PROBE = "primitive_case12_retry_probe"
NODE_STORAGE_PROBE = "primitive_node_storage_probe"
V8_STORAGE_PROBE = "primitive_v8_storage_probe"
PYTHON_STORAGE_PROBE = "primitive_python_storage_probe"
STORAGE_PROBES = {"Node": NODE_STORAGE_PROBE, "V8": V8_STORAGE_PROBE, "CPython": PYTHON_STORAGE_PROBE}
STORAGE_OPTIONS = {"node-storage": "Node", "v8-storage": "V8", "python-storage": "CPython"}
GUEST_SQL_PROBE = "primitive_guest_sql_binding_probe"
GUEST_SQL_CHILD_REPLY_PROBE = "primitive_guest_sql_child_reply_probe"
GUEST_SQL_PROBES = (GUEST_SQL_PROBE, GUEST_SQL_CHILD_REPLY_PROBE)
GUEST_SQL_CHILD_REPLY_OPTION = "guest-sql-child-reply"
GUEST_SQL_OPTIONS = {"node-sql-binding": "Node", "v8-sql-binding": "V8", "python-sql-binding": "CPython"}
GUEST_NAMED_PROBE = "primitive_guest_named_retry_probe"
GUEST_NAMED_OPTION = "guest-named-retry"
GUEST_RUNTIME_OPTIONS = (GUEST_SQL_CHILD_REPLY_OPTION, GUEST_NAMED_OPTION)
BINDING_PROBES = (*GUEST_SQL_PROBES, GUEST_NAMED_PROBE)
SQL_MINORITY_PROBE = "primitive_sql_leader_minority_probe"
BINDING_CAPACITY_PROBE = "primitive_binding_capacity_leader_probe"
BINDING_CAPACITY_FORWARD_SOURCE = "primitive_binding_capacity_forwarded_source_probe"
BINDING_CAPACITY_FORWARD_TARGET = "primitive_binding_capacity_forwarded_target_probe"
BINDING_CAPACITY_OPTIONS = {
    "binding-capacity": BINDING_CAPACITY_PROBE,
    "binding-capacity-forwarded-source": BINDING_CAPACITY_FORWARD_SOURCE,
    "binding-capacity-forwarded-target": BINDING_CAPACITY_FORWARD_TARGET,
}
BINDING_CAPACITY_KILLS = {
    BINDING_CAPACITY_PROBE: 2,
    BINDING_CAPACITY_FORWARD_SOURCE: 2,
    BINDING_CAPACITY_FORWARD_TARGET: 1,
}
SQL_REPLACEMENT_PROBE = "primitive_sql_managed_replacement_probe"
PROBE_COMPLETION = {
    KV_PUBLIC_PROBE: "KV public binding probe checked SDK, native and Axum",
    KV_LEASE_EXPIRY_PROBE: "KV probe observed physical lease expiry and preserved the original state",
    CASE12_RETRY_PROBE: "Case 12 probe checked public results, authorization, and exact SDK receipt replay",
    **{case: f"{runtime} storage checked writes, independent cells and original results across voters"
       for runtime, case in STORAGE_PROBES.items()},
    GUEST_SQL_PROBE: "guest SQL binding probe checked lost reply, keyed replay, exact child receipt, and distinct RF3 groups",
    GUEST_SQL_CHILD_REPLY_PROBE: "guest SQL child reply probe recovered the exact committed result",
    GUEST_NAMED_PROBE: "guest named retry probe checked exact buffered and streamed child receipts",
    SQL_MINORITY_PROBE: "SQL probe observed minority refusal on all paths and recovered the original state after catch-up",
    SQL_REPLACEMENT_PROBE: "managed SQL replacement preserved both groups and their original state",
    **dict.fromkeys(BINDING_CAPACITY_OPTIONS.values(),
                    "original dependent receipts settled after an RF3 process kill at all target limits"),
}
# Process slots and initial voters per scenario. A standby has an observed
# container identity before the test starts its daemon.
SLOTS = {"retry": (3, 3), "leader": (4, 3), "movement": (4, 3), "archive": (4, 3),
         "disaster": (6, 3), "shutdown": (3, 3), "clock": (3, 3)}
QUEUE_LIFECYCLE = {"disaster", "movement", "callback", "nested", "shutdown", "redeploy", "due-work", "archive"}
EVENT_DEPLOYMENT_ENTRIES = {"outbox-inbox", "event-stream", "event-catalog", "cell-event-log", "cell-kv-sql", "cell-storage", "cell-queue"}
RETRY_ENTRIES = {"sql-binding", "kv-binding", "kv-operator-revisions", "kv-stateless-identity", "queue",
                 *EVENT_DEPLOYMENT_ENTRIES}
MANAGED_LEADER_ENTRIES = {"cell-queue", "sql-binding", "kv-binding", "kv-operator-revisions", "kv-stateless-identity", "queue"}
# The deployment axes every cell of an execution shares, plus the batched
# entry, minimum and occupancy of the default batching.
SHARED = ("backend", "feature", "image", "namespace", "minimum", "occupancy", "provider")
ROLES = ("application", "cli", "test", "voter")


def sha_file(path):
    with open(path, "rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def source_manifest(repository=ROOT, revision="HEAD"):
    """Hash the committed inputs copied into the primitive Docker image."""
    command = ["git", "archive", revision, "--", "Cargo.toml", "Cargo.lock", "crates", "vendor",
               "examples", "tools", "packages/cellar-sdk"]
    inputs = {}
    links = {}
    with subprocess.Popen(command, cwd=repository, stdout=subprocess.PIPE) as archive:
        with tarfile.open(fileobj=archive.stdout, mode="r|") as files:
            for entry in files:
                if entry.isfile():
                    with files.extractfile(entry) as stream:
                        inputs[entry.name] = hashlib.file_digest(stream, "sha256").hexdigest()
                elif entry.issym():
                    links[entry.name] = posixpath.normpath(posixpath.join(posixpath.dirname(entry.name), entry.linkname))
        require(archive.wait() == 0 and inputs, "Could not read primitive source from Git archive")

    def staged(name):
        path = Path(name)
        return (not set(path.parts) & {".git", ".cellar", "node_modules", "__pycache__"}
                and path.name != ".DS_Store" and path.suffix != ".pyc")

    for name in links:
        if staged(name):
            target = links[name]
            seen = {name}
            while target in links and target not in seen:
                seen.add(target)
                target = links[target]
            require(target in inputs, f"Could not hash primitive source link {name}")
            inputs[name] = inputs[target]
    return {name: digest for name, digest in inputs.items() if staged(name)}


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
        schedule = list(coverage.SCOPED_SCENARIOS[scenario][1]) if scenario in coverage.SCOPED_SCENARIOS else sorted(faults)
        execution["cells"].append({"cell": cell, "configuration": config, "faults": schedule})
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


def outbox_reply_build(executions):
    """Outbox cells cut a stream append reply, so their voters need the
    reply-loss build. No other cell may qualify on that build."""
    outbox = {planned["entry"] == "outbox-inbox" for planned in executions}
    require(len(outbox) == 1, "Outbox cells run alone on the reply-loss build")
    return True in outbox


def voter_deployment(planned):
    """Select the application binding without changing the evidence axes."""
    kv_entries = {"kv-binding", "kv-operator-revisions", "kv-stateless-identity"}
    deployment = {**planned["deployment"], "target": "kv" if planned["entry"] in kv_entries else "sql"}
    if planned["entry"] == "queue":
        deployment["target"] = "queue"
    if planned["entry"] in EVENT_DEPLOYMENT_ENTRIES:
        deployment["target"] = "events"
    if (planned["entry"], planned["scenario"], deployment.get("namespace")) == ("cell-queue", "leader", "unmanaged"):
        deployment["static_repair"] = True
    if planned["scenario"] == "clock":
        deployment["clock_control"] = True
    if planned.get("case") == CASE12_RETRY_PROBE:
        deployment["case12"] = True
    if planned.get("guest_storage_retry") or planned.get("guest_storage_leader"):
        deployment["guest_storage_retry"] = True
    if planned.get("case") in GUEST_SQL_PROBES or planned.get("guest_sql_retry"):
        deployment["guest_sql_binding"] = True
    if planned.get("case") == GUEST_NAMED_PROBE or planned.get("guest_named_retry"):
        deployment["guest_named_binding"] = True
    if planned.get("guest_queue_retry"):
        deployment.update(target="queue", guest_queue_binding=True)
    case = planned.get("case")
    if case in BINDING_CAPACITY_OPTIONS.values():
        deployment.update(binding_capacity=True, physical_controls=True)
        if case != BINDING_CAPACITY_PROBE:
            deployment["binding_capacity_forwarded"] = True
    queue_retry = (planned["entry"], planned["scenario"]) == ("queue", "retry")
    # The EventStream driver redeploys every voter onto a declared successor.
    queue_lifecycle = planned["entry"] == "cell-queue" and planned["scenario"] in QUEUE_LIFECYCLE
    if queue_lifecycle and planned["scenario"] == "disaster":
        deployment["queue_disaster"] = True
    if queue_lifecycle and planned["scenario"] == "movement":
        deployment["queue_movement"] = True
    if queue_lifecycle and planned["scenario"] == "redeploy":
        deployment["queue_redeploy"] = True
    if queue_lifecycle and planned["scenario"] == "archive":
        deployment["queue_archive"] = True
    if queue_retry or planned["entry"] == "event-stream" or queue_lifecycle:
        deployment["physical_controls"] = True
    # The Queue drivers read leases and dead letters, and the catalog driver
    # reads EventStream catalogs, through the signed operator.
    if planned["entry"] in {"kv-operator-revisions", "queue", "event-catalog"}:
        deployment["operator_credentials"] = True
    return deployment


def case12_retry_probe(execution):
    config = execution["deployment"]
    require(execution["entry"] in {"auxiliary", "codecs"} and execution["scenario"] == "retry"
            and config["backend"] == "cell-group-raft" and config["feature"] == "native",
            "The case 12 probe needs a native auxiliary or codecs retry deployment")
    return {**execution, "case": CASE12_RETRY_PROBE, "diagnostic": True}


def kv_probe(execution):
    require(execution["entry"] == "kv-binding" and execution["scenario"] == "retry",
            "The KV public probe needs a KV retry deployment")
    return {**execution, "case": KV_PUBLIC_PROBE, "diagnostic": True}


def kv_lease_expiry_probe(execution):
    require(execution["entry"] == "kv-binding" and execution["scenario"] == "clock",
            "The KV lease-expiry probe needs a KV clock deployment")
    return {**execution, "case": KV_LEASE_EXPIRY_PROBE, "diagnostic": True,
            "deployment": {**execution["deployment"], "lease_expiry_probe": True}}


def is_storage_retry(execution, runtime):
    deployment = execution["deployment"]
    entry = coverage.PYTHON_STORAGE_ENTRY if runtime == "CPython" else coverage.NODE_STORAGE_ENTRY
    return (execution["entry"] == entry and execution["scenario"] == "retry"
            and deployment["feature"] == GUEST_FEATURES[runtime])


def storage_probe(execution, runtime="Node"):
    deployment = execution["deployment"]
    require(is_storage_retry(execution, runtime) and deployment["namespace"] == "unmanaged"
            and deployment["minimum"] == "quorum"
            and deployment["image"] == "materialized" and deployment["occupancy"] == 1,
            f"The {runtime} storage probe needs the unmanaged materialized Quorum storage retry deployment")
    return {**execution, "case": STORAGE_PROBES[runtime], "diagnostic": True}


def guest_storage_retry(execution, runtime="V8"):
    require(runtime in GUEST_FEATURES, "Unknown guest storage retry runtime")
    require(execution["case"] == "primitives_storage_sql_kv_atomicity"
            and len(execution["cells"]) == 1 and execution["cells"][0]["configuration"]["path"] == "sdk",
            f"The {runtime} storage retry driver requires the exact SDK storage cell")
    deployment = execution["deployment"]
    quorum = (deployment["minimum"] == "quorum" and deployment["image"] in {"materialized", "extents"}
              and deployment["occupancy"] in {1, 2})
    configuration = execution["cells"][0]["configuration"]
    s3 = coverage.guest_archive_retry_profile(execution["entry"], execution["scenario"], configuration)
    namespace = deployment["namespace"]
    require(is_storage_retry(execution, runtime) and namespace in {"managed", "unmanaged"} and (quorum or s3)
            and all(deployment[key] == configuration[key] for key in SHARED),
            f"The {runtime} storage retry driver needs a managed or unmanaged Quorum or S3 deployment "
            "with one or two cells per group")
    return {**execution, "guest_storage_retry": runtime}


def guest_storage_leader(execution, runtime):
    """Select a managed guest storage cell for case 14's leader schedule."""
    require(runtime in GUEST_FEATURES, "Unknown guest storage leader runtime")
    entry = coverage.PYTHON_STORAGE_ENTRY if runtime == "CPython" else coverage.NODE_STORAGE_ENTRY
    cells, deployment = execution["cells"], execution["deployment"]
    require(execution["entry"] == entry and execution["scenario"] == "leader"
            and execution["case"] == "primitives_leader_loss_quorum_refusal_and_restart"
            and deployment["feature"] == GUEST_FEATURES[runtime] and deployment["namespace"] == "managed"
            and deployment["image"] in {"materialized", "extents"} and deployment["minimum"] in {"quorum", "s3"}
            and deployment["occupancy"] in {1, 2} and len(cells) == 1
            and cells[0]["configuration"]["path"] == "sdk"
            and all(deployment[key] == cells[0]["configuration"][key] for key in SHARED),
            f"The {runtime} storage leader driver needs one managed SDK storage leader cell")
    return {**execution, "guest_storage_leader": runtime}


def require_guest_sql_retry_profile(execution, runtime, *, diagnostic=False):
    require(runtime in GUEST_FEATURES, "Unknown guest SQL retry runtime")
    feature = GUEST_FEATURES[runtime]
    entry, cells, deployment = execution["entry"], execution["cells"], execution["deployment"]
    require(execution["case"] == "primitives_sql_sessions_kv_ttl_and_revision_conditions"
            and deployment["feature"] == feature and len(cells) == 1
            and coverage.guest_sql_child_retry_profile(entry, execution["scenario"], cells[0]["configuration"])
            and coverage.same_config(deployment, {key: cells[0]["configuration"][key] for key in SHARED})
            and (not diagnostic or (deployment["namespace"] == "unmanaged" and deployment["minimum"] == "quorum"
                                    and deployment["image"] == "materialized" and deployment["occupancy"] == 1)),
            f"The {runtime} SQL probe needs the exact unmanaged materialized Quorum SQL retry cell"
            if diagnostic else f"The {runtime} SQL retry driver needs a managed or unmanaged Quorum or S3 SDK SQL-binding retry cell")


def guest_sql_probe(execution, runtime, *, child_reply=False):
    require_guest_sql_retry_profile(execution, runtime, diagnostic=True)
    case = GUEST_SQL_CHILD_REPLY_PROBE if child_reply else GUEST_SQL_PROBE
    return {**execution, "case": case, "diagnostic": True}


def guest_sql_retry(execution, runtime):
    require_guest_sql_retry_profile(execution, runtime)
    return {**execution, "guest_sql_retry": runtime}


def guest_named_probe(execution, runtime):
    feature = GUEST_FEATURES[runtime]
    deployment = execution["deployment"]
    require(execution["entry"] == f"{feature}-named-cell-bindings" and execution["scenario"] == "retry"
            and execution["case"] == "primitives_http_rpc_and_cross_cell_effects"
            and deployment["backend"] == "cell-group-raft" and deployment["feature"] == feature
            and deployment["namespace"] in {"managed", "unmanaged"}
            and deployment["image"] in {"materialized", "extents"}
            and deployment["minimum"] in {"quorum", "s3"} and deployment["occupancy"] in {1, 2}
            and deployment["provider"] == "none" and len(execution["cells"]) == 1
            and coverage.same_config(execution["cells"][0]["configuration"], {**deployment, "path": "sdk"}),
            f"The {runtime} named retry probe needs the exact SDK named-cell retry cell")
    return {**execution, "case": GUEST_NAMED_PROBE, "diagnostic": True}


def guest_named_retry(execution, runtime):
    require(runtime in GUEST_FEATURES, "Unknown guest named retry runtime")
    entry, cells, deployment = execution["entry"], execution["cells"], execution["deployment"]
    require(execution["case"] == "primitives_http_rpc_and_cross_cell_effects"
            and deployment["feature"] == GUEST_FEATURES[runtime] and len(cells) == 1
            and coverage.guest_named_child_retry_profile(entry, execution["scenario"], cells[0]["configuration"])
            and coverage.same_config(deployment, {key: cells[0]["configuration"][key] for key in SHARED}),
            f"The {runtime} named retry driver needs a managed or unmanaged Quorum or S3 SDK named-cell retry cell")
    return {**execution, "guest_named_retry": runtime}


def guest_queue_retry(execution, runtime):
    """Select a packaged guest Queue retry cell for case 4."""
    require(runtime in GUEST_FEATURES, "Unknown guest Queue retry runtime")
    feature = GUEST_FEATURES[runtime]
    entry, cells, deployment = execution["entry"], execution["cells"], execution["deployment"]
    require(entry == f"{feature}-queue" and execution["case"] == "primitives_queue_leases_ack_retry_and_dead_letter"
            and deployment["feature"] == feature and len(cells) == 1
            and coverage.guest_binding_retry_profile(entry, execution["scenario"], cells[0]["configuration"])
            and coverage.same_config(deployment, {key: cells[0]["configuration"][key] for key in SHARED}),
            f"The {runtime} Queue retry driver needs a managed or unmanaged Quorum or S3 SDK guest Queue retry cell")
    return {**execution, "guest_queue_retry": runtime}


def sql_probe(execution, replace):
    require(execution["entry"] == "sql-binding" and execution["scenario"] == "leader",
            "The SQL probe needs a SQL leader deployment")
    require(not replace or execution["deployment"]["namespace"] == "managed",
            "The replacement probe needs a managed namespace")
    case = SQL_REPLACEMENT_PROBE if replace else SQL_MINORITY_PROBE
    return {**execution, "case": case, "diagnostic": True}


def binding_capacity_probe(execution, option="binding-capacity"):
    require((execution["entry"], execution["scenario"]) == ("sql-binding", "leader"),
            "The dependent capacity probe needs a SQL leader deployment")
    deployment = execution["deployment"]
    require((deployment["namespace"], deployment["feature"], deployment["occupancy"]) == ("managed", "native", 2)
            and deployment["image"] in ("materialized", "extents") and deployment["minimum"] in ("quorum", "s3"),
            "The dependent capacity probe requires managed native RF3 occupancy two")
    return {**execution, "case": BINDING_CAPACITY_OPTIONS[option], "diagnostic": True}


def queue_compatibility(planned):
    return planned.get("entry") == "cell-queue" and planned["scenario"] == "compatibility" and (
        planned["deployment"]["feature"] in ("native", "native-no-default", "mixed")
        or (planned["deployment"]["feature"] in coverage.CELL_QUEUE_APPS
            and planned["deployment"]["backend"] in ("fleet", "bucket")))


def execution_slots(planned):
    if queue_compatibility(planned):
        backend = planned["deployment"]["backend"]
        require(backend in ("fleet", "bucket", "cell-group-raft"), "Unexpected queue backend")
        return (3, 3) if backend == "cell-group-raft" else (1, 1)
    if planned.get("entry") == "cell-queue" and planned["scenario"] in QUEUE_LIFECYCLE | {"bounds"}:
        if planned["scenario"] == "disaster":
            require(planned["deployment"]["namespace"] == "unmanaged", "Managed disaster requires fleet fencing")
            return 6, 3
        if planned["scenario"] == "movement":
            require(planned["deployment"]["namespace"] == "managed",
                    "Unmanaged movement needs a physical transfer controller")
            return 4, 3
        return 3, 3
    require(planned["scenario"] in SLOTS, f"No slot plan for {planned['scenario']}")
    slots, initial = SLOTS[planned["scenario"]]
    if planned.get("diagnostic") and planned["case"] in (SQL_MINORITY_PROBE, *BINDING_CAPACITY_OPTIONS.values()):
        return initial, initial
    managed_leader = (planned["scenario"] == "leader"
                      and planned["deployment"]["namespace"] == "managed"
                      and (planned["entry"] in MANAGED_LEADER_ENTRIES or planned.get("guest_storage_leader")))
    static_leader = (planned.get("entry") == "cell-queue" and planned["scenario"] == "leader"
                     and planned["deployment"]["namespace"] == "unmanaged")
    require(slots == initial or managed_leader or static_leader or (planned.get("diagnostic") and planned["case"] == SQL_REPLACEMENT_PROBE),
            f"The {planned['scenario']} scenario still needs a fault driver for its standby slots")
    return slots, initial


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
    require(len(slots) == len(processes) == len({slot["slot"] for slot in slots})
            and len(processes) == len({process["id"] for process in processes})
            and {slot["process"] for slot in slots} == {process["id"] for process in processes},
            "Every planned process needs exactly one distinct slot")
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


def source_revision(repository=ROOT):
    revision = subprocess.run(["git", "rev-parse", "HEAD"], cwd=repository, check=True,
                              capture_output=True, text=True).stdout.strip()
    dirty = bool(subprocess.run(["git", "status", "--porcelain", "--untracked-files=no"], cwd=repository,
                                check=True, capture_output=True, text=True).stdout.strip())
    return revision, dirty


def node_storage_from_revision(repository, revision):
    """Stage only the app and runtime SDK files recorded by the selected commit."""
    raw = subprocess.check_output(
        ["git", "archive", revision, "--", *coverage.NODE_STORAGE_FILES.values()], cwd=repository)
    with tarfile.open(fileobj=io.BytesIO(raw), mode="r:") as archive:
        files = {}
        for name, source in coverage.NODE_STORAGE_FILES.items():
            member = archive.getmember(source)
            require(member.isfile() and 0 < member.size <= coverage.MAX_PACKAGE_BYTES,
                    f"Expected a bounded regular source file at {source}")
            files[name] = archive.extractfile(member).read()
    return coverage.pack_node_storage(files)


def write_guest_artifact(path, data):
    """Publish a complete file once and refuse incompatible reuse of the report."""
    with tempfile.NamedTemporaryFile(dir=path.parent) as pending:
        pending.write(data)
        pending.flush()
        try:
            os.link(pending.name, path)
        except FileExistsError:
            require(not path.is_symlink() and path.read_bytes() == data,
                    f"The report binds a different guest artifact at {path.name}. Use a new report.")


def stage_guest(report, repository=ROOT, *, binary_dir=None):
    """Prepare the Node storage application role for a source-bound physical run."""
    revision, _ = source_revision(repository)
    try:
        package = node_storage_from_revision(repository, revision)
    except (coverage.CoverageError, KeyError, tarfile.TarError) as error:
        raise RunnerError(str(error)) from error
    return stage_guest_package(report, revision, package, binary_dir=binary_dir)


def stage_guest_package(report, revision, package, *, feature="javascript", runtime="node", provenance=None,
                        binary_dir=None):
    directory = report / (binary_dir or Path("binaries") / feature)
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / "application.tar"
    manifest = {"id": f"{feature}-{runtime}-storage-application", "role": "application", "feature": feature,
                "source_revision": revision,
                "artifact": {"path": str(target.relative_to(report)), "sha256": coverage.sha(package)}}
    if provenance is not None:
        manifest["build"] = provenance
    record = directory / "application.json"
    encoded = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode()
    if record.exists():
        require(record.read_bytes() == encoded, "The report binds a different guest manifest. Use a new report.")
    write_guest_artifact(target, package)
    write_guest_artifact(record, encoded)
    return manifest


def stage_v8_guest(lab, image, report, revision, manifest, *, binary_dir=None):
    package = coverage.pack_storage(read_v8_package(lab, image), coverage.V8_STORAGE_FILES, "V8")
    coverage.verify_v8_storage(package, manifest)
    provenance = {"image": image, "source_inputs_sha256": coverage.source_digest([
        {"path": path, "sha256": digest} for path, digest in manifest.items()
    ])}
    return stage_guest_package(report, revision, package, runtime="v8", provenance=provenance,
                               binary_dir=binary_dir)


def stage_python_guest(lab, image, report, revision, manifest, *, binary_dir=None):
    package = coverage.pack_storage(read_python_package(lab, image), coverage.PYTHON_STORAGE_FILES,
                                    "CPython", limit=coverage.MAX_PYTHON_PACKAGE_BYTES)
    coverage.verify_python_storage(package, manifest)
    provenance = {"image": image, "source_inputs_sha256": coverage.source_digest([
        {"path": path, "sha256": digest} for path, digest in manifest.items()
    ])}
    return stage_guest_package(report, revision, package, feature="python", runtime="cpython", provenance=provenance,
                               binary_dir=binary_dir)


def stage_verified_guest(lab, image, report, revision, manifest, runtime, *, binary_dir=None):
    """Stage the source-bound application and return its verified mount files."""
    if runtime == "V8":
        guest = stage_v8_guest(lab, image, report, revision, manifest, binary_dir=binary_dir)
        verify = coverage.verify_v8_storage
    elif runtime == "CPython":
        guest = stage_python_guest(lab, image, report, revision, manifest, binary_dir=binary_dir)
        verify = coverage.verify_python_storage
    else:
        require(runtime == "Node", "Unknown guest storage runtime")
        guest = stage_guest(report, binary_dir=binary_dir)
        verify = coverage.verify_node_storage
    require(guest["source_revision"] == revision, "The staged package comes from another revision")
    artifact = guest["artifact"]
    return artifact, verify(coverage.Artifacts(report).bytes(artifact), manifest)


def record_attempt(report, attempt):
    path = report / "attempts.json"
    attempts = json.loads(path.read_text()) if path.exists() else []
    attempts.append(attempt)
    write_json(path, attempts)


def check_cells(report, directory, contexts, platform):
    """Check every cell; a Docker run against its execution's event journal."""
    checks = {}
    journal = directory / "journal.jsonl" if platform == "docker" else None
    for context in contexts:
        try:
            result = coverage.check_run(report, report / context, directory / "output.log", journal_path=journal,
                                        development=platform == "development")
            checks[context] = {"passed": True, **result}
        except (OSError, ValueError, KeyError, TypeError) as error:
            checks[context] = {"passed": False, "error": str(error)}
    return checks


def run_execution(platform, report, planned, binaries, revision, dirty, timeout, *, binary_dir=None):
    """Deploy one planned execution on `platform`, run its exact case and check every cell."""
    compatibility = queue_compatibility(planned) and platform.name == "docker"
    require(compatibility or planned["deployment"]["backend"] == "cell-group-raft",
            "Compatibility cells need their own slot plans")
    slots, _ = execution_slots(planned)
    diagnostic = planned.get("diagnostic", False)
    entry, scenario = planned["entry"], planned["scenario"]
    retry = scenario == "retry" and entry in RETRY_ENTRIES
    guest_leader = planned.get("guest_storage_leader")
    leader = scenario == "leader" and slots == 4 and (entry in MANAGED_LEADER_ENTRIES or guest_leader)
    clock = scenario == "clock" and entry in {"kv-binding", "queue", "cell-queue"} and platform.name == "docker"
    guest_retry = planned.get("guest_storage_retry")
    sql_retry = planned.get("guest_sql_retry")
    named_retry = planned.get("guest_named_retry")
    queue_retry = planned.get("guest_queue_retry")
    binding_capacity = planned["case"] in BINDING_CAPACITY_OPTIONS.values()
    if guest_retry:
        require(platform.name == "docker", f"The {guest_retry} storage retry driver requires Docker")
        guest_storage_retry(planned, guest_retry)
    if guest_leader:
        require(platform.name == "docker", f"The {guest_leader} storage leader driver requires Docker")
        guest_storage_leader(planned, guest_leader)
    if sql_retry:
        require(platform.name == "docker", f"The {sql_retry} SQL retry driver requires Docker")
        require_guest_sql_retry_profile(planned, sql_retry)
    if named_retry:
        require(platform.name == "docker", f"The {named_retry} named retry driver requires Docker")
        guest_named_retry(planned, named_retry)
    if queue_retry:
        require(platform.name == "docker", f"The {queue_retry} Queue retry driver requires Docker")
        guest_queue_retry(planned, queue_retry)
    cell_queue_bounds = (entry, scenario) == ("cell-queue", "bounds")
    lifecycle = entry == "cell-queue" and scenario in QUEUE_LIFECYCLE and platform.name == "docker"
    require(diagnostic or retry or leader or clock or cell_queue_bounds or lifecycle or compatibility
            or guest_retry or sql_retry or named_retry or queue_retry,
            f"No deployed driver for {planned['name']}")
    ident = platform.ident
    attempt = {"execution": ident, "name": planned["name"], "platform": platform.name, "case": planned["case"],
               "cells": [cell["cell"] for cell in planned["cells"]], "source_revision": revision,
               "dirty_source": dirty, "evidence": False, "passed": False, "diagnostic": diagnostic}
    directory = report / "executions" / ident
    started = time.monotonic()
    contexts = []
    try:
        processes, slot_records, rustfs = platform.deploy(slots, binaries["voter"], ident)
        _, contexts = write_plan(report, ident, planned, platform.name, revision, binaries, processes,
                                 slot_records, rustfs)
        feature = planned["deployment"]["feature"]
        argv = [str((binary_dir or Path("binaries") / feature) / "test"), planned["case"]]
        if planned["case"] in STORAGE_PROBES.values():
            argv.extend(slot["endpoints"]["public"] for slot in slot_records)
        elif binding_capacity:
            # This prebuilt diagnostic prints its completion to stdout. Keep
            # libtest's captured output separate from the exact status line.
            argv.extend(("--exact", "--test-threads=1", "--show-output"))
        else:
            argv.extend(("--exact", "--test-threads=1", "--nocapture"))
        # libtest's status lines and the evidence markers are the command's
        # standard output, which the verifier reads intact. Diagnostics and
        # failures go to standard error, kept beside it.
        output, errors, code = platform.run_test(report, ident, argv, timeout)
        for name, data in (("output.log", output), ("stderr.log", errors)):
            (directory / name).write_text(redact(data.decode(errors="replace"), platform.secret_values()))
        attempt.update(argv=argv, exit_code=code)
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        attempt["error"] = redact(str(error), platform.secret_values())
    finally:
        attempt["voter_exits"] = platform.stop()
        attempt["restarts"] = platform.restarts
        attempt["seconds"] = round(time.monotonic() - started, 1)
    if getattr(platform, "journal_path", None) is not None and directory.exists():
        shutil.copy2(platform.journal_path, directory / "journal.jsonl")
    if contexts and attempt.get("exit_code") == 0:
        if diagnostic:
            try:
                output = (directory / "output.log").read_text()
                if planned["case"] in STORAGE_PROBES.values():
                    require(output.splitlines() == [planned["case"]], "The storage driver did not complete its exact probe")
                else:
                    coverage.exact_test(output, planned["case"], None)
                if planned["case"] in (*STORAGE_PROBES.values(), *BINDING_PROBES, CASE12_RETRY_PROBE):
                    require(attempt["voter_exits"] == {slot: 0 for slot in range(slots)},
                            "The probe's voters did not exit cleanly")
                killed = BINDING_CAPACITY_KILLS.get(planned["case"])
                if killed is not None:
                    kill_exit = 128 + signal.SIGKILL if platform.name == "docker" else -signal.SIGKILL
                    expected_exits = {slot: kill_exit if slot == killed else 0 for slot in range(slots)}
                    require(attempt["voter_exits"] == expected_exits,
                            f"The capacity probe requires SIGKILL of slot {killed} and clean survivor exits")
                completion = output if binding_capacity else (directory / "stderr.log").read_text()
                require(PROBE_COMPLETION[planned["case"]] in completion.splitlines(),
                        "The probe did not exercise its deployment")
                if planned["case"] == KV_LEASE_EXPIRY_PROBE:
                    attempt["lease_expiry"] = check_lease_expiry_journal(platform.lease_expiry, directory)
                attempt["passed"] = True
            except (OSError, ValueError, RunnerError) as error:
                attempt["error"] = str(error)
        else:
            attempt["checks"] = check_cells(report, directory, contexts, platform.name)
            attempt["passed"] = all(check["passed"] for check in attempt["checks"].values())
            if compatibility and attempt["voter_exits"] != {slot: 0 for slot in range(slots)}:
                attempt.update(passed=False, error="The compatibility fixture did not exit cleanly")
            for runtime, driver in ((guest_retry, "storage"), (sql_retry, "SQL"), (named_retry, "named"),
                                    (queue_retry, "Queue")):
                if runtime and attempt["voter_exits"] != {slot: 0 for slot in range(slots)}:
                    attempt.update(passed=False, error=f"The {runtime} {driver} retry voters did not exit cleanly")
    attempt["evidence"] = attempt["passed"] and not diagnostic and platform.name == "docker" and not dirty
    if directory.exists():
        write_json(directory / "attempt.json", attempt)
    record_attempt(report, attempt)
    return attempt


def check_lease_expiry_journal(expiry, directory):
    require(expiry is not None, "The runner did not observe a joined lease-expiry fence")
    process = expiry["process"]
    journal = coverage.read_journal((directory / "journal.jsonl").read_bytes())
    steps = (("container", "pause", None, None), ("container", "unpause", None, None),
             ("container", "die", "exitCode", {str(expiry["exit_code"])}))
    require(coverage.journal_match(journal, 0, steps, process) is not None,
            "Docker journal lacks the suspended voter's resume and exit")
    require(sum(entry[:3] == ("runner-clock", "offset", process)
                and entry[3].get("before") == "0" and entry[3].get("after") == "-30000"
                for entry in journal) == 1, "The fenced voter lacks its suspended rewind")
    return expiry


def artifact(report, path):
    return {"path": str(path.relative_to(report)), "sha256": sha_file(path)}


def report_binaries(report, feature, revision, binary_dir):
    require(feature in coverage.FEATURES, f"Unknown report feature {feature}")
    feature_dir = Path("binaries") / feature
    require(binary_dir == feature_dir
            or (binary_dir.parent == feature_dir and coverage.matches(binary_dir.name, coverage.SHA)),
            f"Invalid staged {feature} executable directory")
    directory = report / binary_dir
    prefix = feature if binary_dir == feature_dir else f"{feature}-{binary_dir.name}"
    binaries = {role: {"id": f"{prefix}-{role}", "role": role, "source_revision": revision,
                       "feature": feature, "artifact": artifact(report, directory / role)}
                for role in ("voter", "cli", "test")}
    if feature in ("native", "native-no-default", "mixed"):
        application = {**binaries["voter"], "id": f"{prefix}-application", "role": "application"}
    else:
        staged = coverage.read_json((directory / "application.json").read_bytes())
        require(isinstance(staged, dict) and staged.get("feature") == feature and staged.get("role") == "application"
                and staged.get("source_revision") == revision and coverage.matches(staged.get("id"), coverage.ID),
                f"Staged {feature} application role or source revision differs")
        package = artifact(report, directory / "application.tar")
        require(staged.get("artifact") == package and package["sha256"] != binaries["voter"]["artifact"]["sha256"],
                f"Staged {feature} application package differs")
        application = {"id": f"{prefix}-application", "role": "application", "source_revision": revision,
                       "feature": feature, "artifact": package}
    return {**binaries, "application": application}


def assemble(report, repository=ROOT):
    """Write the format-1 report from the passing Docker runs and return it.

    It cites one passing run per cell. Its status is `acceptance` only when the
    inventory is reviewed and every cell has a passing run; it is `failed` when
    a cell was attempted and none of its runs passed, and `diagnostic`
    otherwise. Development runs are never cited.
    """
    attempts = json.loads((report / "attempts.json").read_text())
    passing = [attempt for attempt in attempts
               if attempt["passed"] and attempt["evidence"] and not attempt.get("diagnostic")]
    revisions = {attempt["source_revision"] for attempt in passing}
    require(len(revisions) <= 1, "Passing runs come from more than one source revision")
    inventory = load_inventory(repository)
    expected = dict(coverage.cells(inventory))
    revision = next(iter(revisions), None)
    binaries_by_dir = {}
    runs, cited = [], set()
    for attempt in passing:
        directory = report / "executions" / attempt["execution"]
        journal = artifact(report, directory / "journal.jsonl")
        test_path = Path(attempt["argv"][0])
        for context_path in sorted(attempt["checks"]):
            context = json.loads((report / context_path).read_text())
            if context["cell"] in cited:
                continue
            cited.add(context["cell"])
            feature = context["configuration"]["feature"]
            binary_dir = test_path.parent
            if binary_dir not in binaries_by_dir:
                binaries_by_dir[binary_dir] = report_binaries(report, feature, revision, binary_dir)
            binaries = binaries_by_dir[binary_dir]
            require(binaries["test"]["feature"] == feature and attempt["argv"][0] == binaries["test"]["artifact"]["path"]
                    and context.get("binaries") == {role: binary["artifact"]["sha256"] for role, binary in binaries.items()},
                    f"The staged {feature} binaries differ from {context_path}")
            artifacts = report / context["artifact_prefix"]
            runs.append({"cell": context["cell"], "case": context["case"], "configuration": context["configuration"],
                         "binaries": {role: binary["id"] for role, binary in binaries.items()},
                         "command": {"argv": attempt["argv"], "exit_code": attempt["exit_code"],
                                     "output": artifact(report, directory / "output.log")},
                         "journal": journal,
                         "observations": artifact(report, artifacts / "observations.json"),
                         "ledger": artifact(report, artifacts / "ledger.json")})
    attempted = {cell for attempt in attempts if not attempt.get("diagnostic") for cell in attempt["cells"]}
    if inventory["status"] == "reviewed" and cited == set(expected):
        status = "acceptance"
    elif attempted - cited:
        status = "failed"
    else:
        status = "diagnostic"
    # The source inputs are the image's embedded manifest, which preflight
    # matched to this checkout; a task evidence record carries the same list.
    manifest = source_manifest(repository, revision or "HEAD")
    inputs = [{"path": path, "sha256": digest} for path, digest in sorted(manifest.items())]
    write_json(report / "source-inputs.json", inputs)
    package = repository / coverage.PACKAGE
    value = {"format": 1, "status": status, "source_revision": revision,
             "source_inputs_sha256": coverage.source_digest(inputs),
             "contracts": {name: coverage.sha((package / name).read_bytes()) for name in coverage.CONTRACTS},
             "binaries": [binary for directory in sorted(binaries_by_dir)
                          for binary in binaries_by_dir[directory].values()],
             "runs": sorted(runs, key=lambda run: run["cell"])}
    write_json(report / "report.json", value)
    return {"status": status, "inventory_cells": len(expected), "cited_cells": len(cited),
            "attempted_cells": len(attempted), "attempts": len(attempts)}


def interrupted(signum, _frame):
    # Unwind through each execution's `finally`, which stops its processes. A
    # backgrounded runner can inherit an ignored SIGINT, so SIGTERM does too.
    raise KeyboardInterrupt(f"signal {signum}")


def main():
    for number in (signal.SIGINT, signal.SIGTERM):
        signal.signal(number, interrupted)
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=("plan", "run", "assemble", "stage-guest"))
    parser.add_argument("--entry", action="append", help="limit to these inventory entries")
    parser.add_argument("--scenario", action="append", help="limit to these scenarios")
    parser.add_argument("--namespace", action="append", choices=("managed", "unmanaged", "ordinary"))
    parser.add_argument("--only", action="append", help="run: only these planned execution names")
    parser.add_argument("--probe", choices=("kv-public-binding", "kv-lease-expiry", *STORAGE_OPTIONS, *GUEST_SQL_OPTIONS,
                                          *GUEST_RUNTIME_OPTIONS, "sql-minority", "sql-managed-replacement",
                                          *BINDING_CAPACITY_OPTIONS, CASE12_RETRY_OPTION),
                        help="run: diagnose selected executions without recording acceptance evidence")
    parser.add_argument("--runtime", choices=GUEST_FEATURES,
                        help="select the packaged runtime for the SQL child reply or named retry probe")
    retry = parser.add_mutually_exclusive_group()
    retry.add_argument("--node-storage-retry", action="store_const", const="Node", dest="guest_retry_runtime",
                       help="run: use the compiled driver for selected Node storage retry profiles")
    retry.add_argument("--v8-storage-retry", action="store_const", const="V8", dest="guest_retry_runtime",
                       help="run: use the compiled driver for selected V8 storage retry profiles")
    retry.add_argument("--python-storage-retry", action="store_const", const="CPython", dest="guest_retry_runtime",
                       help="run: use the compiled driver for selected CPython storage retry profiles")
    retry.add_argument("--guest-sql-retry", choices=GUEST_FEATURES,
                       help="run: exercise selected packaged SQL profiles with exact child reply loss")
    retry.add_argument("--guest-named-retry", choices=GUEST_FEATURES,
                       help="run: exercise selected packaged named Fetch profiles with exact child reply loss")
    retry.add_argument("--guest-queue-retry", choices=GUEST_FEATURES,
                       help="run: exercise selected packaged Queue profiles with a lost publish reply")
    retry.add_argument("--guest-storage-leader", choices=GUEST_FEATURES,
                       help="run: drive selected managed packaged storage profiles through case 14's leader faults")
    parser.add_argument("--platform", choices=("docker", "development"), help="run: where the voters run")
    parser.add_argument("--report", type=Path, help="run, assemble: the report root")
    parser.add_argument("--private", type=Path, help="run: private per-execution state, outside the report")
    parser.add_argument("--timeout", type=int, default=1800, help="run: seconds for each test command")
    parser.add_argument("--voter-log", default="warn", help="run: the voters' RUST_LOG filter")
    development = parser.add_argument_group("development platform")
    development.add_argument("--voter", type=Path, help="the representative application's voter executable")
    development.add_argument("--cli", type=Path, help="the compiled cellar CLI")
    development.add_argument("--test", type=Path, help=f"the {TEST} test executable")
    development.add_argument("--rustfs", default=shutil.which("rustfs") or "rustfs", help="native RustFS server")
    docker = parser.add_argument_group("Docker platform")
    docker.add_argument("--image", help="the primitive coverage image's immutable ID (sha256:...)")
    docker.add_argument("--colima-profile", help="the dedicated cellar-multi-raft Colima profile")
    docker.add_argument("--colima-home", type=Path, help="the Colima home that holds the profile")
    args = parser.parse_args()
    try:
        require(args.probe is None or args.command == "run", "--probe requires run")
        sql_child_reply = args.probe == GUEST_SQL_CHILD_REPLY_OPTION
        guest_named = args.probe == GUEST_NAMED_OPTION
        runtime_probe = args.probe in GUEST_RUNTIME_OPTIONS
        require(not runtime_probe or args.runtime is not None, f"--probe {args.probe} requires --runtime")
        require(args.runtime is None or runtime_probe,
                f"--runtime requires --probe {GUEST_SQL_CHILD_REPLY_OPTION} or {GUEST_NAMED_OPTION}")
        require(args.guest_retry_runtime is None or (args.command == "run" and args.probe is None and args.platform == "docker"),
                "The compiled storage retry driver requires a Docker run without --probe")
        require(args.guest_sql_retry is None or (args.command == "run" and args.probe is None and args.platform == "docker"),
                "The compiled guest SQL retry driver requires a Docker run without --probe")
        require(args.guest_named_retry is None or (args.command == "run" and args.probe is None and args.platform == "docker"),
                "The compiled guest named retry driver requires a Docker run without --probe")
        require(args.guest_queue_retry is None or (args.command == "run" and args.probe is None and args.platform == "docker"),
                "The compiled guest Queue retry driver requires a Docker run without --probe")
        require(args.guest_storage_leader is None
                or (args.command == "run" and args.probe is None and args.platform == "docker"),
                "The compiled guest storage leader driver requires a Docker run without --probe")
        if args.command == "stage-guest":
            require(args.report is not None and args.entry == [coverage.NODE_STORAGE_ENTRY],
                    f"stage-guest needs --report and --entry {coverage.NODE_STORAGE_ENTRY}")
            print(json.dumps(stage_guest(args.report.resolve()), indent=2))
            return 0
        if args.command == "assemble":
            require(args.report is not None, "assemble needs --report")
            print(json.dumps(assemble(args.report.resolve()), indent=2))
            return 0
        executions = plan(load_inventory(), args.entry, args.scenario, args.namespace)
        if args.command == "plan":
            print(json.dumps({"executions": len(executions),
                              "cells": sum(len(execution["cells"]) for execution in executions),
                              "names": [execution["name"] for execution in executions]}, indent=2))
            return 0
        require(args.platform is not None and args.report is not None and args.private is not None,
                "run needs --platform, --report and --private")
        report, private = args.report.resolve(), args.private.resolve()
        require(not private.is_relative_to(report) and not report.is_relative_to(private),
                "Keep private state outside the report root")
        if args.only:
            executions = [execution for execution in executions if execution["name"] in args.only]
            require(len(executions) == len(set(args.only)), "Unknown planned execution name")
        require(executions, "No planned execution selected")
        runtime = args.runtime or STORAGE_OPTIONS.get(args.probe) or GUEST_SQL_OPTIONS.get(args.probe)
        guest_sql = sql_child_reply or args.probe in GUEST_SQL_OPTIONS
        guest_batch = any((args.guest_retry_runtime, args.guest_sql_retry, args.guest_named_retry,
                           args.guest_queue_retry, args.guest_storage_leader))
        compiled_guest = guest_batch or guest_sql or guest_named
        if args.guest_retry_runtime is not None:
            runtime = args.guest_retry_runtime
            executions = [guest_storage_retry(execution, runtime) for execution in executions]
        if args.guest_sql_retry is not None:
            runtime = args.guest_sql_retry
            executions = [guest_sql_retry(execution, runtime) for execution in executions]
        if args.guest_named_retry is not None:
            runtime = args.guest_named_retry
            executions = [guest_named_retry(execution, runtime) for execution in executions]
        if args.guest_queue_retry is not None:
            runtime = args.guest_queue_retry
            executions = [guest_queue_retry(execution, runtime) for execution in executions]
        if args.guest_storage_leader is not None:
            runtime = args.guest_storage_leader
            executions = [guest_storage_leader(execution, runtime) for execution in executions]
        if args.probe == CASE12_RETRY_OPTION:
            require(args.platform == "docker", "The case 12 retry probe uses an isolated Docker bridge")
            executions = [case12_retry_probe(execution) for execution in executions]
        elif args.probe is not None:
            require(len(executions) == 1, "--probe requires exactly one execution selected by --only")
            if args.probe == "kv-public-binding":
                executions = [kv_probe(executions[0])]
            elif args.probe == "kv-lease-expiry":
                require(args.platform == "docker", "The KV lease-expiry probe requires Docker")
                executions = [kv_lease_expiry_probe(executions[0])]
            elif args.probe in BINDING_CAPACITY_OPTIONS:
                executions = [binding_capacity_probe(executions[0], args.probe)]
            elif guest_sql:
                require(args.platform == "docker", f"The {runtime} SQL probe requires Docker")
                executions = [guest_sql_probe(executions[0], runtime, child_reply=sql_child_reply)]
            elif guest_named:
                require(args.platform == "docker", f"The {runtime} named retry probe requires Docker")
                executions = [guest_named_probe(executions[0], runtime)]
            elif runtime is not None:
                require(args.platform == "docker", f"The {runtime} storage probe requires Docker")
                executions = [storage_probe(executions[0], runtime)]
            else:
                require(args.platform == "docker", "The SQL leader probes require the Docker platform")
                executions = [sql_probe(executions[0], replace=args.probe == "sql-managed-replacement")]
        feature = GUEST_FEATURES[runtime] if runtime is not None else "native"
        ordinary = any(item["deployment"]["backend"] in ("fleet", "bucket") for item in executions)
        compatibility = all(queue_compatibility(item) for item in executions)
        if ordinary or compatibility:
            require(compatibility and args.platform == "docker" and runtime is None and
                    all((item["deployment"]["backend"] != "cell-group-raft") == ordinary for item in executions),
                    "Run ordinary CellQueue deployments separately with one feature image")
            feature = executions[0]["deployment"]["feature"]
        runtime = runtime or "Node"
        unsupported = sorted({execution["deployment"]["feature"] for execution in executions} - {feature})
        require(not unsupported, "Application package still needed for feature modes: " + ", ".join(unsupported))
        report.mkdir(parents=True, exist_ok=True)
        revision, dirty = source_revision()
        binary_dir = Path("binaries") / feature
        if args.platform == "docker":
            require(None not in (args.image, args.colima_profile, args.colima_home),
                    "the Docker platform needs --image, --colima-profile and --colima-home")
            require(not dirty, "The Docker platform runs only a committed, clean source")
            event_append_reply = outbox_reply_build(executions)
            lab = Colima(args.colima_profile, args.colima_home)
            guest = allocate_guest_run(lab)
            voter_slots = max(execution_slots(planned)[0] for planned in executions)
            manifest = source_manifest(revision=revision)
            build_feature = "native" if compatibility else feature
            selection = {"ordinary": True} if ordinary else {}
            if compatibility:
                queue_feature = lab.docker("image", "inspect", "--format",
                                           '{{index .Config.Labels "io.cellar.primitive.queue-feature"}}', args.image)
                require(queue_feature == feature, "CellQueue feature differs from the selected image")
            digests = preflight(lab, args.image, revision, manifest, voter_slots=max(3, voter_slots),
                                feature=build_feature, **selection,
                                runtime=runtime, guest_storage_retry=compiled_guest,
                                sql_child_reply=sql_child_reply or args.guest_sql_retry is not None
                                or args.guest_named_retry is not None, event_append_reply=event_append_reply or feature == "mixed")
            binary_dir /= digests["voter"] if ordinary else args.image.removeprefix("sha256:")
            package_files, application = None, None
            if ordinary and feature in coverage.CELL_QUEUE_APPS:
                # The host compiles this exact source into its executable. Archive the
                # language handler independently for review and release verification.
                name = coverage.CELL_QUEUE_APPS[feature]
                source = ROOT / "examples" / "primitive-guest-storage" / name
                package = coverage.pack_storage({name: source.read_bytes()}, [name], feature)
                coverage.verify_cell_queue_app(package, manifest, feature)
                staged = stage_guest_package(report, revision, package, feature=feature,
                                             runtime="cell-queue", binary_dir=binary_dir)
                application = staged["artifact"]["sha256"]
            elif build_feature != "native":
                artifact, package_files = stage_verified_guest(lab, args.image, report, revision, manifest, runtime,
                                                               binary_dir=binary_dir)
                application = artifact["sha256"]
            binaries = stage_image(lab, args.image, report, f"{guest}/report", digests,
                                   feature=build_feature, application=application, runtime=runtime, **selection,
                                   guest_storage_retry=compiled_guest, binary_dir=binary_dir)
            if ordinary and feature in coverage.CELL_QUEUE_APPS:
                require(application != binaries["voter"], "Expected a separate CellQueue handler")
                binaries["application"] = application
            binaries = {role: binaries[role] for role in sorted(ROLES)}

            def platform(planned, ident):
                deployment = voter_deployment(planned)
                deployment["feature"] = build_feature
                return Docker(lab, args.image, guest, private / ident, planned["deployment"]["namespace"],
                              deployment, ident, args.voter_log, package_files=package_files, runtime=runtime,
                              binary_dir=binary_dir)
        else:
            require(None not in (args.voter, args.cli, args.test),
                    "the development platform needs --voter, --cli and --test")
            binaries = stage_binaries(report, args.voter, args.cli, args.test)
            staged = {role: report / "binaries/native" / role for role in ("voter", "cli")}

            def platform(planned, ident):
                deployment = voter_deployment(planned)
                return Development(private / ident, staged, args.rustfs, planned["deployment"]["namespace"],
                                   deployment, args.voter_log)
        failed = 0
        for index, planned in enumerate(executions):
            if guest_batch and index:
                require(not lab.docker("ps", "-q", "--filter", f"label={LABEL}"),
                        "A previous execution left guest containers running")
            ident = execution_id(report, planned["name"], private)
            selected = platform(planned, ident)
            selected.ident = ident
            attempt = run_execution(selected, report, planned, binaries, revision, dirty, args.timeout,
                                    binary_dir=binary_dir)
            failed += not attempt["passed"]
            print(json.dumps({key: attempt.get(key) for key in ("execution", "passed", "exit_code", "seconds",
                                                                 "restarts", "error")}), flush=True)
        print(json.dumps({"executions": len(executions), "failed": failed, "platform": args.platform,
                          "evidence": args.platform == "docker" and not dirty and args.probe is None}))
        return 1 if failed else 0
    except (OSError, ValueError, RunnerError, subprocess.SubprocessError) as error:
        print(f"primitive runner: {error}", file=sys.stderr)
        return 1
    except KeyboardInterrupt as error:
        print(f"primitive runner: stopped by {error}", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
