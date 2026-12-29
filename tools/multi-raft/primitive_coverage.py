#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Independent CG-17 coverage admission. Read artifacts; never run their commands.

The export audit derives the public API from rustdoc rather than trusting a
producer's symbol list.
"""

import argparse
import base64
from collections import Counter
import hashlib
import hmac
import heapq
import io
import itertools
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import tarfile
import tempfile

ROOT = Path(__file__).resolve().parents[2]
PACKAGE = Path("tools/multi-raft/release")
CONTRACTS = ("primitive-inventory.json", "primitive-coverage-requirements.json",
             "primitive-coverage.schema.json")
LANGUAGE_ROOTS = {
    "javascript": {"packages/cellule-sdk/index.d.ts", "packages/cellule-sdk/rpc/index.d.ts",
                   "packages/cellule-sdk/rpc/client.d.ts"},
    "python": {"crates/cellule-python/python/cellule.py", "crates/cellule-python/python/cellule_rpc.pyi"},
}
SDK_ROOTS = {"crates/cellule/sdk.rs", "crates/cellule/application/mod.rs",
             "crates/cellule/application/consensus/mod.rs"}.union(*LANGUAGE_ROOTS.values())
DOCUMENTED_REFUSALS = {"cellule::sdk::sql::Database::dump": "SQL_ERROR"}
FAMILIES = {"storage-sql-kv", "queue", "event-stream", "workflow", "alarms-cron",
            "filesystem", "payload", "http-rpc", "websocket", "container", "other"}
STATEFUL_FAMILIES = FAMILIES - {"http-rpc", "websocket", "other"}
CLOCK_ENTRIES = {"cell-queue", "kv-binding", "queue", "workflow", "alarms-cron"}
CLOCK_DIRECTIONS = {"clock-forward", "clock-backward"}
KV_TTL_READBACKS = {"kv-ttl-absent", "kv-ttl-survived"}
KV_OPERATOR_VALUE_BYTES = 1024 * 1024 + 1
FEATURES = ("native", "native-no-default", "python", "javascript", "mixed")
AXES = {"image": ["materialized", "extents"], "namespace": ["managed", "unmanaged"],
        "minimum": ["quorum", "s3"], "occupancy": [1, 2]}
SCENARIOS = {
    "retry": (None, {"commit-reply-lost", "same-id-reconciled"}),
    "leader": ("primitives_leader_loss_quorum_refusal_and_restart",
               {"leader-killed", "quorum-refused", "follower-caught-up", "voter-replaced", "retained-restart"}),
    "movement": ("primitives_split_merge_placement_and_wakeup",
                 {"cell-moved", "split", "merge", "placed", "parked", "woken", "controller-restarted"}),
    "archive": ("primitives_archive_outage_reclaim_and_recovery",
                {"rustfs-unavailable", "archive-debt-bounded", "rustfs-returned", "log-reclaimed", "archive-restored"}),
    "disaster": ("primitives_zero_quorum_fresh_incarnation",
                 {"old-writers-fenced", "voter-disk-erased", "fresh-incarnation", "fresh-quorum", "old-token-refused"}),
    "shutdown": ("primitives_cancellation_capacity_and_joined_shutdown",
                 {"request-cancelled", "capacity-refused", "owner-revoked", "joined-close", "obligations-resumed"}),
    "clock": ("primitives_clock_discontinuities_and_timer_generations",
              {"clock-forward", "clock-backward", "clock-leader-changed",
               "process-suspended", "process-resumed", "timer-recovered"}),
}
# These contracts supplement the common lifecycle for the listed native
# entries. In particular an ordinary lost reply cannot stand in for a
# callback interruption, a deployment refusal, or a restart without traffic.
SCOPED_SCENARIOS = {
    "bounds": (
        "primitives_capability_inventory_and_deployment_bounds",
        ("bounds-refused", "fallback-absent", "bounds-admitted", "provenance-refused"),
        {"alarms-cron", "auxiliary", "blob", "cell-event-log", "cell-kv-sql", "cell-queue", "cell-storage",
         "cell-workflow", "codecs", "container", "event-catalog", "event-stream", "filesystem", "http-rpc",
         "kv-binding", "kv-operator-revisions", "kv-stateless-identity", "named-cell-bindings",
         "outbox-inbox", "public-ingress", "queue", "raft-sql-effects", "sql-binding", "unkernel", "websocket",
         "workflow"},
    ),
    "callback": (
        "primitives_async_callbacks_commit_and_retry",
        ("callback-held", "await-unlocked", "callback-reentered", "callback-cancelled",
         "commit-reply-lost", "leader-killed", "same-id-reconciled"),
        {"alarms-cron", "blob", "cell-event-log", "cell-kv-sql", "cell-queue", "cell-storage", "cell-workflow",
         "container", "event-stream", "filesystem", "kv-binding", "kv-stateless-identity",
         "named-cell-bindings", "outbox-inbox", "queue", "raft-sql-effects", "sql-binding", "unkernel", "workflow"},
    ),
    "closure": (
        "primitives_blob_filesystem_recovery_closure",
        ("payload-acknowledged", "log-reclaimed", "payload-missing", "admission-refused",
         "old-writers-fenced", "voter-disk-erased", "fresh-incarnation", "closure-restored"),
        {"blob", "filesystem"},
    ),
    "nested": (
        "primitives_async_nested_transactions_and_output_gates",
        ("transaction-held", "leader-killed", "continuation-released", "stale-settlement-refused",
         "output-gated", "commit-reply-lost", "submitted-ambiguous", "rejection-proven",
         "same-id-reconciled"),
        {"cell-event-log", "cell-kv-sql", "cell-queue", "cell-storage", "cell-workflow", "filesystem",
         "raft-sql-effects", "sql-binding"},
    ),
    "fence": (
        "primitives_external_execution_fence_and_reconciliation",
        ("intent-committed", "callback-held", "leader-killed", "split", "merge", "stale-result-refused",
         "generation-fenced", "provider-unavailable-refused", "commit-reply-lost", "same-id-reconciled"),
        {"container", "http-rpc", "unkernel", "workflow"},
    ),
    "due-work": (
        "primitives_due_work_recovery_without_requests",
        ("work-due", "leader-killed", "parked", "woken", "work-resumed", "generation-isolated",
         "undeployed"),
        {"alarms-cron", "cell-queue", "container", "event-stream", "filesystem", "outbox-inbox", "queue",
         "unkernel", "workflow"},
    ),
    "horizon": (
        "primitives_receipt_retention_pruning_and_recreation",
        ("receipt-retained", "receipt-pruned", "retention-expired", "stale-refused", "purged", "recreated",
         "cell-moved", "archive-restored", "partial-transfer-settled"),
        {"cell-event-log", "event-stream", "kv-stateless-identity", "named-cell-bindings", "outbox-inbox",
         "queue", "sql-binding", "workflow"},
    ),
    "redeploy": (
        "primitives_schema_definition_and_deployment_changes",
        ("obligations-pending", "schema-changed", "change-refused", "mixed-refused",
         "stale-executor-refused", "undeployed", "redeployed", "obligations-resumed"),
        {"alarms-cron", "blob", "cell-event-log", "cell-kv-sql", "cell-queue", "cell-storage", "cell-workflow",
         "container", "event-stream", "filesystem", "named-cell-bindings", "outbox-inbox", "queue",
         "raft-sql-effects", "sql-binding", "unkernel", "workflow"},
    ),
}


def scoped_requirements():
    return {key: {"case": case, "faults": list(faults), "entries": sorted(entries)}
            for key, (case, faults, entries) in SCOPED_SCENARIOS.items()}


EPHEMERAL_SCENARIOS = ("retry", "leader", "movement", "shutdown")
FORWARDED_SCENARIOS = ("retry", "leader", "shutdown")
LANGUAGE_SCENARIOS = {
    "cell-storage": tuple(name for name in SCENARIOS if name != "clock"),
    "alarms-cron": tuple(name for name in SCENARIOS if name != "clock"),
    "filesystem": tuple(name for name in SCENARIOS if name != "clock"),
    "websocket": EPHEMERAL_SCENARIOS,
    "sql-binding": FORWARDED_SCENARIOS,
    "kv-binding": FORWARDED_SCENARIOS,
    "queue": FORWARDED_SCENARIOS,
    "http-rpc": FORWARDED_SCENARIOS,
    "named-cell-bindings": FORWARDED_SCENARIOS,
}
# The verifier itself proves these cases. Every other CG-17 case needs a
# required cell, or plan.py would accept its named test's ordinary pass alone.
VALIDATOR_CASES = frozenset({"primitives_complete_coverage_evidence", "primitives_coverage_manifest_and_rejection"})
LEADER_FAULT_ORDER = ("leader-killed", "quorum-refused", "follower-caught-up", "voter-replaced", "retained-restart")
ROLES = {"application", "voter", "cli", "test"}
# Only constrained Docker voters are evidence. Development runs execute the same
# drivers against unconstrained native processes to check flow and shape.
PLATFORMS = ("docker", "development")
ID = re.compile(r"[a-z][a-z0-9-]{0,95}")
CASE = re.compile(r"primitives_[a-z0-9_]{1,100}")
SHA = re.compile(r"[0-9a-f]{64}")
REVISION = re.compile(r"[0-9a-f]{40}")
MAX_JSON = 32 * 1024 * 1024
MAX_CELLS = 32768
SYMBOL_ROOTS = ("cellule::sdk::", "cellule_container::")
LANGUAGE_SYMBOL_ROOTS = {"javascript": ("@cellule/sdk::", "@cellule/sdk/rpc::"),
                         "python": ("cellule.", "cellule_rpc.")}
MAX_UNCLASSIFIED = 32768
NODE_STORAGE_ENTRY = "javascript-cell-storage"
PYTHON_STORAGE_ENTRY = "python-cell-storage"
GUEST_SQL_SYMBOLS = {"javascript-sql-binding": "@cellule/sdk::Context.sql().query",
                     "python-sql-binding": "cellule.Context.sql().query"}
GUEST_NAMED_SYMBOLS = {
    "javascript-named-cell-bindings": ("@cellule/sdk::Context.cell().fetch", "@cellule/sdk::Context.cell().fetchStream"),
    "python-named-cell-bindings": ("cellule.Context.namespace().get_by_name().fetch",
                                   "cellule.Context.namespace().get_by_name().fetch_stream"),
}
GUEST_SQL_CLIENT = re.compile(r"52434231[0-9a-f]{24}")
GUEST_ARCHIVE_CELL = re.compile(r"StorageProbe:[0-9a-f]{64}")
GROUP_COMPONENT = re.compile(r"[0-9a-f]{32}")
GUEST_CHILD_GROUP = re.compile(r"sql/[0-9a-f]{32}/[0-9a-f]{32}")
# Guest Queue symbols by language, each with the delivery decisions its record
# covers. The send settles none; its record is the original send receipt.
GUEST_QUEUE_DECISIONS = ("ack", "retry", "retry-all", "ack-all")
GUEST_QUEUE_SYMBOLS = {
    "javascript": {"@cellule/sdk::Context.queue().send": (), "@cellule/sdk::Application.queue": GUEST_QUEUE_DECISIONS,
                   "@cellule/sdk::Context.settle": GUEST_QUEUE_DECISIONS},
    "python": {"cellule.Context.queue().send": (), "cellule.Message.ack": ("ack",), "cellule.Message.retry": ("retry",),
               "cellule.Batch.retry_all": ("retry-all",), "cellule.Batch.ack_all": ("ack-all",)},
}
# Each guest source queue by occupancy, with its dead-letter queue and batches
# in delivery order. The original is acknowledged beside a message retried to
# exhaustion, whose second delivery shares its batch with an acknowledged
# filler; a pair is then retried and acknowledged as whole batches.
GUEST_QUEUES = {
    "primitive-guest-q0": ("primitive-dlq0", (
        (("original", 1, "ack"), ("dead", 1, "retry")),
        (("dead", 2, "retry"), ("filler", 1, "ack")),
        (("pair-first", 1, "retry-all"), ("pair-second", 1, "retry-all")),
        (("pair-first", 2, "ack-all"), ("pair-second", 2, "ack-all")))),
    "primitive-guest-q1": ("primitive-dlq1", (
        (("neighbor-a", 1, "retry"), ("neighbor-b", 1, "retry")),
        (("neighbor-a", 2, "retry"), ("neighbor-b", 2, "retry")))),
}
GUEST_QUEUE_PUBLISHED = (("original", "ack"), ("dead", "retry"), ("filler", "ack"), ("pair-first", "batch"),
                         ("pair-second", "batch"))
CELL_QUEUE_APPS = {
    "javascript": {"cell_queue.mjs": "examples/primitive-guest-storage/cell_queue.mjs",
                   "sdk.mjs": "packages/cellule-sdk/index.js"},
    "python": {"cell_queue.py": "examples/primitive-guest-storage/cell_queue.py"},
}


def verify_cell_queue_app(data, source_inputs, feature):
    sources = CELL_QUEUE_APPS[feature]
    files = unpack_storage(data, list(sources), feature)
    for name, path in sources.items():
        require(sha(files[name]) == source_inputs.get(path),
                f"CellQueue {feature} handler differs from committed source at {path}")


NODE_STORAGE_FILES = {
    "app.mjs": "examples/primitive-guest-storage/app.mjs",
    "package.json": "examples/primitive-guest-storage/package.json",
    "node_modules/@cellule/sdk/index.js": "packages/cellule-sdk/index.js",
    "node_modules/@cellule/sdk/package.json": "packages/cellule-sdk/package.json",
}
V8_STORAGE_FILES = frozenset({"app.bundle.js", "app.bundle.js.json", "v8-source.sha256"})
V8_STORAGE_SOURCE_PREFIXES = ("examples/primitive-guest-storage/", "packages/cellule-sdk/", "tools/javascript/")
V8_STORAGE_INPUTS = {
    "../../packages/cellule-sdk/index.js": "packages/cellule-sdk/index.js",
    "app.mjs": "examples/primitive-guest-storage/app.mjs",
}
V8_STORAGE_LOCK = "examples/primitive-guest-storage/package-lock.json"
MAX_PACKAGE_BYTES = 1024 * 1024
PYTHON_STORAGE_INPUTS = {
    name: f"examples/primitive-guest-storage/{name}"
    for name in ("app.py", "python_descriptor.json", "schema.sql")
}
PYTHON_STORAGE_FILES = frozenset(PYTHON_STORAGE_INPUTS) | {"python-inventory.json"}
MAX_PYTHON_PACKAGE_BYTES = 4 * MAX_PACKAGE_BYTES

# The compiled export audit. Rustdoc JSON is unstable; the pinned toolchain's
# format is accepted only after the walker below is reviewed against it.
RUSTDOC_FORMAT = 60
MAX_RUSTDOC = 512 * 1024 * 1024
RUSTDOC_FLAGS = ("-Zunstable-options", "--output-format", "json", "--document-hidden-items")
# Feature selections for one `cargo doc` of every audited crate, so features
# unify as in an application build of those packages.
EXPORT_MODES = {"native": (), "native-no-default": ("--no-default-features",), "mixed": ("--all-features",)}
UNKERNEL_ROOT = "cellule_container::unkernel"
# Audited roots and the workspace crates whose items they re-export.
EXPORT_CRATES = {"cellule": "cellule", "cellule_container": "cellule-container", "cellule_native": "cellule-native",
                 "cellule_logic": "cellule-logic", "cellule_ltx": "cellule-ltx", "cellule_egress": "cellule-egress"}
EXPORT_ROOTS = (("cellule::sdk", "cellule", ("sdk",)), ("cellule_container", "cellule_container", ()))
TYPE_KINDS = {"struct", "enum", "union", "trait"}
NAMESPACES = {**dict.fromkeys(("module", "extern_crate", "struct", "enum", "union", "trait", "trait_alias",
                               "type_alias", "extern_type", "primitive"), "type"),
              **dict.fromkeys(("function", "constant", "static", "variant"), "value"),
              **dict.fromkeys(("macro", "proc_macro"), "macro")}
HIDDEN = re.compile(r"#\[doc\((?:[^()]*,\s*)?hidden\b")


class CoverageError(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise CoverageError(message)


def fields(value, names, label):
    require(isinstance(value, dict) and set(value) == set(names.split()),
            f"Invalid {label} fields")


def array(value, limit, label):
    require(isinstance(value, list) and 0 < len(value) <= limit, f"Invalid {label} length")
    return value


def matches(value, pattern):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def text(value):
    return isinstance(value, str) and 0 < len(value) <= 4096 and bool(value.strip())


def unique(values, label):
    require(all(isinstance(value, str) for value in values), f"Invalid {label} value")
    result = set(values)
    require(len(result) == len(values), f"Duplicate {label}")
    return result


def read_json(data):
    def object_pairs(pairs):
        unique([key for key, _ in pairs], "JSON key")
        return dict(pairs)

    def constant(value):
        raise CoverageError(f"Non-finite JSON number: {value}")

    require(0 < len(data) <= MAX_JSON, "Invalid JSON artifact size")
    return json.loads(data, object_pairs_hook=object_pairs, parse_constant=constant)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def pack_node_storage(files):
    """Encode the runtime files in a reproducible, regular-file-only tar."""
    return pack_storage(files, NODE_STORAGE_FILES, "Node")


def pack_storage(files, expected, runtime, *, limit=MAX_PACKAGE_BYTES):
    require(set(files) == set(expected), f"Unexpected {runtime} storage package members")
    require(sum(len(data) for data in files.values()) <= limit,
            f"{runtime} storage package exceeds its size bound")
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode="w", format=tarfile.USTAR_FORMAT) as package:
        for name, data in sorted(files.items()):
            member = tarfile.TarInfo(name)
            member.size, member.mode = len(data), 0o644
            package.addfile(member, io.BytesIO(data))
    archive = output.getvalue()
    require(len(archive) <= limit, f"{runtime} storage package exceeds its size bound")
    return archive


def unpack_storage(data, expected, runtime, *, limit=MAX_PACKAGE_BYTES):
    require(0 < len(data) <= limit, f"{runtime} storage package exceeds its size bound")
    try:
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as archive:
            members = archive.getmembers()
            require([member.name for member in members] == sorted(expected),
                    f"Unexpected or duplicate {runtime} storage package member")
            files = {}
            for member in members:
                require(member.isfile() and 0 < member.size <= limit,
                        f"Expected a bounded regular package member at {member.name}")
                files[member.name] = archive.extractfile(member).read()
    except tarfile.TarError as error:
        raise CoverageError(f"Invalid {runtime} storage package archive") from error
    require(data == pack_storage(files, expected, runtime, limit=limit),
            f"Noncanonical {runtime} storage package archive")
    return files


def verify_node_storage(data, source_inputs):
    """Check the archive and every member against verified source-input digests."""
    files = unpack_storage(data, NODE_STORAGE_FILES, "Node")
    for name, source in NODE_STORAGE_FILES.items():
        require(sha(files[name]) == source_inputs.get(source),
                f"Node storage package differs from committed source at {source}")
    return files


def verify_v8_storage(data, source_inputs):
    """Check the image-built bundle's bytes and locked inputs against its build inventory."""
    files = unpack_storage(data, V8_STORAGE_FILES, "V8")
    sources = sorted((path, digest) for path, digest in source_inputs.items()
                     if path.startswith(V8_STORAGE_SOURCE_PREFIXES))
    expected = "".join(f"{digest}  {path}\n" for path, digest in sources).encode()
    require(files["v8-source.sha256"] == expected, "The V8 build inputs differ from committed source")
    inventory = read_json(files["app.bundle.js.json"])
    fields(inventory, "format engine profile bundle_sha256 package_lock_sha256 inputs", "V8 bundle inventory")
    require(type(inventory["format"]) is int and inventory["format"] == 1
            and inventory["engine"] == "v8@152.2.0" and inventory["profile"] == "cellule-buffered-v1",
            "Unexpected V8 bundle engine or profile")
    require(inventory["inputs"] == sorted(V8_STORAGE_INPUTS)
            and all(matches(source_inputs.get(path), SHA) for path in V8_STORAGE_INPUTS.values()),
            "The V8 bundle inputs differ from committed source")
    require(matches(source_inputs.get(V8_STORAGE_LOCK), SHA)
            and inventory["package_lock_sha256"] == source_inputs[V8_STORAGE_LOCK],
            "The V8 bundle package lock differs from committed source")
    require(inventory["bundle_sha256"] == sha(files["app.bundle.js"]),
            "The V8 bundle SHA-256 differs from its build inventory")
    return files


def verify_javascript_storage(data, source_inputs):
    """Select the packaged runtime by its canonical archive layout."""
    require(0 < len(data) <= MAX_PACKAGE_BYTES, "JavaScript storage package exceeds its size bound")
    try:
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as archive:
            first = archive.next()
    except tarfile.TarError as error:
        raise CoverageError("Invalid JavaScript storage package archive") from error
    if first is not None and first.name == min(V8_STORAGE_FILES):
        return verify_v8_storage(data, source_inputs)
    return verify_node_storage(data, source_inputs)


def verify_python_storage(data, source_inputs):
    """Bind the packaged application and capture to the committed source."""
    files = unpack_storage(data, PYTHON_STORAGE_FILES, "CPython", limit=MAX_PYTHON_PACKAGE_BYTES)
    for name, path in PYTHON_STORAGE_INPUTS.items():
        require(sha(files[name]) == source_inputs.get(path),
                f"CPython storage package differs from committed source at {path}")
    inventory = read_json(files["python-inventory.json"])
    require(isinstance(inventory, dict), "Invalid CPython storage inventory")
    require(type(inventory.get("format")) is int and inventory["format"] == 1
            and inventory.get("version") == "3.14.5"
            and (inventory.get("target"), inventory.get("soabi")) in (
                ("aarch64-unknown-linux-gnu", "cpython-314-aarch64-linux-gnu"),
                ("x86_64-unknown-linux-gnu", "cpython-314-x86_64-linux-gnu"),
            )
            and inventory.get("home") == "/usr/local"
            and inventory.get("executable") == "/usr/local/bin/python3.14"
            and inventory.get("module_paths") == [],
            "Unexpected CPython storage inventory layout")
    descriptor = read_json(files["python_descriptor.json"])
    fields(descriptor, "handlers distributions", "CPython storage descriptor")
    require(inventory.get("source") == {
        "filename": "app.py", "sha256": sha(files["app.py"]),
        "descriptor": descriptor["handlers"], "distributions": descriptor["distributions"],
    }, "CPython inventory describes a different application")
    require(isinstance(inventory.get("files"), dict) and inventory["files"]
            and isinstance(inventory.get("prerequisites"), dict) and inventory["prerequisites"],
            "CPython storage inventory lacks filesystem or native dependency evidence")
    return files


def source_digest(source_inputs):
    """Bind to the source inputs already verified by the task evidence gate."""
    return sha(json.dumps(sorted(source_inputs, key=lambda row: row["path"]),
                          sort_keys=True, separators=(",", ":")).encode())


def inside(root, name):
    require(text(name) and not Path(name).is_absolute(), "Expected repository-relative path")
    path = (root / name).resolve()
    require(path.is_relative_to(root), "Coverage artifact escapes repository")
    return path


class Artifacts:
    def __init__(self, root):
        self.root = root.resolve()
        self.verified = {}

    def locate(self, item, allow_empty=False):
        fields(item, "path sha256", "artifact")
        path = inside(self.root, item["path"])
        require(matches(item["sha256"], SHA) and path.is_file() and (allow_empty or path.stat().st_size > 0),
                "Missing, empty or unhashed coverage artifact")
        return path

    def path(self, item, allow_empty=False):
        path = self.locate(item, allow_empty)
        if path not in self.verified:
            with path.open("rb") as stream:
                self.verified[path] = hashlib.file_digest(stream, "sha256").hexdigest()
        require(self.verified[path] == item["sha256"], f"Coverage artifact hash mismatch: {item['path']}")
        return path

    def bytes(self, item):
        path = self.locate(item)
        with path.open("rb") as stream:
            data = stream.read(MAX_JSON + 1)
        require(len(data) <= MAX_JSON and sha(data) == item["sha256"],
                "Coverage text artifact exceeds bound or has a different hash")
        return data

    def json(self, item):
        return read_json(self.bytes(item))


def format_one(value):
    return type(value) is int and value == 1


def same_config(actual, expected):
    return actual == expected and type(actual["occupancy"]) is int


def load_contracts(contract_bytes, cases):
    require(set(contract_bytes) == set(CONTRACTS), "Incomplete primitive contracts")
    inventory, requirements, schema = (read_json(contract_bytes[name]) for name in CONTRACTS)
    fields(inventory, "format status sdk_roots entries unclassified", "primitive inventory")
    require(format_one(inventory["format"]) and inventory["status"] in ("partial", "reviewed"),
            "Invalid primitive inventory version/status")
    require(isinstance(inventory["sdk_roots"], dict) and set(inventory["sdk_roots"]) == SDK_ROOTS
            and all(matches(digest, SHA) for digest in inventory["sdk_roots"].values()),
            "Incomplete SDK root provenance")
    entries = array(inventory["entries"], 1024, "primitive inventory")
    seen_ids, seen_symbols, refusals = set(), set(), {}
    native_entries, language_entries = {}, {}
    for entry in entries:
        member_fields = "id family symbols owners schemas bindings refusals state provider paths permission proof ordering recovery case"
        if isinstance(entry, dict) and "language" in entry:
            fields(entry, member_fields + " language native_entry", "language primitive entry")
            language = entry["language"]
            base = entry["native_entry"]
            require(text(language) and language in LANGUAGE_ROOTS and text(base) and base in LANGUAGE_SCENARIOS
                    and entry["id"] == f"{language}-{base}" and entry["paths"] == ["sdk"],
                    "Invalid language primitive applicability")
            symbol_roots = LANGUAGE_SYMBOL_ROOTS[language]
            language_entries[(language, base)] = entry
        else:
            fields(entry, member_fields, "primitive entry")
            symbol_roots = SYMBOL_ROOTS
        ident = entry["id"]
        require(matches(ident, ID) and ident not in seen_ids, "Duplicate/invalid primitive ID")
        seen_ids.add(ident)
        if "language" not in entry:
            native_entries[ident] = entry
        require(text(entry["family"]) and entry["family"] in FAMILIES
                and entry["state"] in ("replicated", "ephemeral", "stateless"),
                "Unclassified primitive family/state")
        require(entry["provider"] in ("none", "rustfs", "container", "external-service"),
                "Unclassified primitive provider")
        symbols = unique(array(entry["symbols"], 2048, "public symbols"), "public symbol")
        require(all(text(symbol) and symbol.startswith(symbol_roots) for symbol in symbols)
                and not symbols & seen_symbols, "Invalid/duplicate qualified public API")
        require(not any(symbol.startswith("cellule_container::") for symbol in symbols)
                or (entry["family"] == "container" and "crates/cellule-container/lib.rs" in entry["owners"]),
                "Container adapter API lacks its owning family/module")
        require(all((symbol == UNKERNEL_ROOT or symbol.startswith(UNKERNEL_ROOT + "::")) == (ident == "unkernel")
                    for symbol in symbols), "Misclassified unkernel export")
        if ident == "unkernel":
            require(UNKERNEL_ROOT in symbols and entry["state"] == "replicated"
                    and "crates/cellule-container/unkernel/mod.rs" in entry["owners"],
                    "Missing replicated unkernel adapter or owner")
        seen_symbols.update(symbols)
        require(isinstance(entry["refusals"], dict) and set(entry["refusals"]) <= symbols
                and all(text(code) for code in entry["refusals"].values()), "Invalid documented refusal inventory")
        refusals.update(entry["refusals"])
        # Component owners include host, storage, protocol and transport modules.
        # Preserve a bounded catalogue as those responsibilities split.
        require(all(text(path) for path in array(entry["owners"], 64, "primitive owners")),
                "Invalid primitive owners")
        for key in ("schemas", "bindings"):
            require(isinstance(entry[key], list) and len(entry[key]) <= 32 and all(text(value) for value in entry[key]),
                    f"Invalid primitive {key}")
        paths = unique(array(entry["paths"], 5, "public paths"), "public path")
        require(paths <= {"sdk", "native", "axum", "cli", "admin"}, "Unknown public path")
        require(all(text(entry[key]) for key in ("permission", "proof", "ordering", "recovery")),
                "Missing primitive contract")
        require(matches(entry["case"], CASE) and entry["case"] in cases, "Unknown primitive case")
    require({entry["family"] for entry in native_entries.values()} == FAMILIES, "Missing required primitive family")
    require(set(language_entries) == set(itertools.product(LANGUAGE_ROOTS, LANGUAGE_SCENARIOS)),
            "Incomplete hybrid language inventory")
    for (language, base), entry in language_entries.items():
        counterpart = native_entries.get(base)
        require(counterpart and all(entry[key] == counterpart[key] for key in ("family", "state", "provider", "case")),
                f"Language primitive classification differs from {base}")
        require(set(entry["owners"]) & LANGUAGE_ROOTS[language], f"Missing language API owner for {entry['id']}")
    # Compiled exports not yet assigned to an entry. `audit-exports` requires
    # this list to equal the audit's result, so it can only shrink by review.
    pending = inventory["unclassified"]
    require(isinstance(pending, list) and len(pending) <= MAX_UNCLASSIFIED
            and all(isinstance(symbol, str) and symbol.startswith(SYMBOL_ROOTS) and text(symbol) for symbol in pending)
            and pending == sorted(set(pending)), "Invalid unclassified export list")
    require(not set(pending) & seen_symbols, "Unclassified export is also classified")
    require(inventory["status"] == "partial" or not pending, "Reviewed inventory retains unclassified exports")
    require(all(refusals.get(symbol) == code for symbol, code in DOCUMENTED_REFUSALS.items()),
            "Missing documented SDK refusal")
    require(STATEFUL_FAMILIES <= {entry["family"] for entry in native_entries.values() if entry["state"] == "replicated"},
            "Missing stateful primitive family coverage")
    require(all(entry["provider"] == "container" for entry in entries if entry["family"] == "container")
            and any(entry["family"] == "payload" and entry["provider"] == "rustfs" for entry in entries),
            "Missing required real provider")

    fields(requirements, "format axes features scenarios language_scenarios scoped_scenarios", "primitive requirements")
    require(format_one(requirements["format"]) and requirements["axes"] == AXES
            and all(type(value) is int for value in requirements["axes"]["occupancy"])
            and requirements["features"] == list(FEATURES), "Incomplete primitive configuration axes")
    require(requirements["scenarios"] == {
        key: {"case": case, "faults": sorted(faults)} for key, (case, faults) in SCENARIOS.items()
    }, "Incomplete primitive fault schedule")
    require(requirements["scoped_scenarios"] == scoped_requirements()
            and all(case in cases and entries <= native_entries.keys()
                    for case, _, entries in SCOPED_SCENARIOS.values()),
            "Incomplete scoped primitive fault schedule")
    require(requirements["language_scenarios"] == {entry: list(scenarios) for entry, scenarios in LANGUAGE_SCENARIOS.items()},
            "Incomplete hybrid language fault schedule")
    require(all(case is None or case in cases for case, _ in SCENARIOS.values()),
            "Primitive fault case is not in the task plan")
    require({"primitives_feature_modes_and_cutover", "primitives_fleet_bucket_regression_and_no_fallback"} <= cases,
            "Missing primitive backend/feature cases")
    require(isinstance(schema, dict) and schema.get("$id") == "urn:cellule:primitive-coverage:1",
            "Invalid primitive coverage schema")
    require(sum(1 for _ in cells(inventory)) <= MAX_CELLS, "Primitive coverage matrix exceeds report bound")
    missing = cases_without_cells(inventory, cases)
    require(inventory["status"] == "partial" or not missing,
            f"Reviewed inventory leaves CG-17 cases without required cells: {', '.join(missing)}")
    return inventory


def cells(inventory):
    """Expand the reviewed axes. A report cannot declare its own applicability."""
    for entry in inventory["entries"]:
        state = entry["state"]
        # The optional Linux adapter is compiled only by the all-features
        # build. Exercise its full lifecycle with that binary.
        mixed_only = entry["id"] == "unkernel"
        feature = "mixed" if mixed_only else entry.get("language", "native")
        if "language" not in entry:
            scenarios = tuple(SCENARIOS) if state == "replicated" else (
                EPHEMERAL_SCENARIOS if state == "ephemeral" else ("retry",))
        else:
            scenarios = LANGUAGE_SCENARIOS[entry["native_entry"]]
        if entry["id"] not in CLOCK_ENTRIES:
            scenarios = tuple(scenario for scenario in scenarios if scenario != "clock")
        scenarios += tuple(name for name, (_, _, entries) in SCOPED_SCENARIOS.items() if entry.get("native_entry", entry["id"]) in entries)
        for scenario, image, namespace, minimum, occupancy, path in itertools.product(
                scenarios, AXES["image"], AXES["namespace"], AXES["minimum"], AXES["occupancy"], entry["paths"]):
            config = {"backend": "cell-group-raft", "feature": feature, "image": image, "namespace": namespace,
                      "minimum": minimum, "occupancy": occupancy, "path": path, "provider": entry["provider"]}
            if scenario in SCOPED_SCENARIOS:
                case, order, _ = SCOPED_SCENARIOS[scenario]
                faults = set(order)
            else:
                case, faults = SCENARIOS[scenario]
            if state != "replicated" and scenario == "retry":
                faults = set()
            yield cell_id(entry, scenario, config), (entry, scenario, case or entry["case"], config, faults)

        if "language" in entry:
            continue
        # Preserve ordinary durability and feature configurations independently
        # of the RF3 matrix; a Fleet result cannot satisfy a Raft cell.
        features = ("mixed",) if mixed_only else FEATURES
        for backend, feature in itertools.product(("fleet", "bucket"), features):
            config = {"backend": backend, "feature": feature, "image": "ordinary", "namespace": "ordinary",
                      "minimum": backend, "occupancy": 1, "path": "sdk", "provider": entry["provider"]}
            case = ("primitives_fleet_bucket_regression_and_no_fallback" if feature == "native"
                    else "primitives_feature_modes_and_cutover")
            yield cell_id(entry, "compatibility", config), (entry, "compatibility", case, config, set())
        raft_features = ("mixed",) if mixed_only else ("native-no-default", "mixed")
        for feature in raft_features:
            config = {"backend": "cell-group-raft", "feature": feature, "image": "materialized",
                      "namespace": "managed", "minimum": "quorum", "occupancy": 1,
                      "path": entry["paths"][0], "provider": entry["provider"]}
            case = "primitives_feature_modes_and_cutover"
            yield cell_id(entry, "compatibility", config), (entry, "compatibility", case, config, set())


def cases_without_cells(inventory, cases):
    """CG-17 cases, other than the verifier's own, that no required cell names."""
    return sorted(cases - VALIDATOR_CASES - {case for _, (_, _, case, _, _) in cells(inventory)})


def cell_id(entry, scenario, config):
    return "/".join(map(str, (entry["id"], scenario, config["backend"], config["feature"], config["image"],
                              config["namespace"], config["minimum"], config["occupancy"], config["path"],
                              config["provider"])))


def run_provenance(run, revision):
    return {"cell": run["cell"], "source_revision": revision, "configuration": run["configuration"],
            "observations_sha256": run["observations"]["sha256"], "ledger_sha256": run["ledger"]["sha256"]}


# --nocapture can put the first proof after libtest's unfinished test line.
MARKER = re.compile(r"^(test \S+ \.\.\. )?cellule_primitive_evidence (\{[^\n]+\})\n", re.M)


def evidence_markers(output):
    """Return the structured evidence records and the output without them."""
    markers = {}
    for match in MARKER.finditer(output):
        marker = read_json(match[2].encode())
        fields(marker, "cell source_revision configuration observations_sha256 ledger_sha256", "test evidence marker")
        ident = marker["cell"]
        require(text(ident) and ident not in markers, "Invalid/duplicate test evidence marker")
        markers[ident] = marker
    # Preserve a libtest prefix while removing only the structured records.
    return markers, MARKER.sub(lambda match: match[1] or "", output)


def exact_test(output, case, expected):
    markers, output = evidence_markers(output)
    require(re.findall(r"^running (\d+) tests?$", output, re.M) == ["1"],
            "Primitive command did not select exactly one test")
    require(re.findall(r"^test (\S+) \.\.\. (?:ok|FAILED|ignored)(?: .*)?$", output, re.M) == [case]
            and re.search(rf"^test {re.escape(case)} \.\.\. ok$", output, re.M) is not None
            and len(re.findall(r"^test result:", output, re.M)) == 1
            and re.search(r"^test result: ok\. 1 passed; 0 failed; 0 ignored; 0 measured;", output, re.M),
            "Primitive command did not pass its exact required case")
    if expected is None:
        require(not markers, "A diagnostic must not emit evidence markers")
    else:
        require(markers.get(expected["cell"]) == expected,
                "Primitive test output lacks matching configuration and artifact provenance")


def check_replacement(group, processes, replacements, restarts):
    proof = group["replacement"]
    fields(proof, "initial joined retained", "group replacement")
    for cut in proof.values():
        fields(cut, "history responder voters term index revision", "quorum membership cut")
        voters = unique(array(cut["voters"], 3, "membership voters"), "membership voter")
        require(cut["history"] == group["history"] and len(voters) == 3 and voters <= processes
                and text(cut["responder"]) and cut["responder"] in voters
                and all(type(cut[field]) is int and cut[field] > 0 for field in ("term", "index", "revision")),
                "Invalid quorum membership cut")
    initial, joined, retained = (proof[phase] for phase in ("initial", "joined", "retained"))
    original = set(initial["voters"])
    current = set(joined["voters"])
    require(original == set(group["voters"]) and len(original - current) == len(current - original) == 1,
            "Replacement must preserve two original voters in each group")
    removed, = original - current
    joining, = current - original
    require((removed, joining) in replacements and joined["responder"] == joining
            and joined["term"] >= initial["term"] and joined["index"] > initial["index"]
            and joined["revision"] > initial["revision"], "Joined voter lacks an advanced membership cut")
    require(restarts.get(joining, 0) > replacements[(removed, joining)]
            and retained["responder"] == joining and set(retained["voters"]) == current
            and retained["term"] >= joined["term"] and retained["index"] >= joined["index"]
            and retained["revision"] == joined["revision"], "Retained voter lacks its joined membership cut")
    return removed, joining


def check_clock_cut(event, voters):
    cut = event["clock"]
    fields(cut, "offset_before_ms offset_after_ms wall_before_ms wall_after_ms mono_before_ms mono_after_ms",
           "voter clock cut")
    require(all(type(number) is int for number in cut.values())
            and all(abs(cut[field]) <= 86_400_000 for field in ("offset_before_ms", "offset_after_ms"))
            and cut["wall_before_ms"] > 0 and cut["wall_after_ms"] > 0
            and 0 <= cut["mono_before_ms"] <= cut["mono_after_ms"]
            and len(event["subjects"]) == 1 and event["subjects"][0] in voters,
            "Invalid voter clock sample or process")
    offset = cut["offset_after_ms"] - cut["offset_before_ms"]
    elapsed = cut["mono_after_ms"] - cut["mono_before_ms"]
    wall_delta = cut["wall_after_ms"] - cut["wall_before_ms"]
    require(abs(offset) >= 50 and (offset > 0) == (event["kind"] == "clock-forward")
            and abs(wall_delta - elapsed - offset) <= 30,
            "Clock samples do not prove the requested jump relative to monotonic time")


def guest_archive_retry_profile(entry, scenario, config):
    feature = {NODE_STORAGE_ENTRY: "javascript", PYTHON_STORAGE_ENTRY: "python"}.get(entry)
    image = config.get("image")
    namespace = config.get("namespace")
    occupancy = config.get("occupancy")
    return (feature is not None and scenario == "retry" and image in ("materialized", "extents")
            and namespace in ("managed", "unmanaged")
            and type(occupancy) is int and occupancy in (1, 2) and config == {
                "backend": "cell-group-raft", "feature": feature, "image": image,
                "namespace": namespace, "minimum": "s3", "occupancy": occupancy,
                "path": "sdk", "provider": "none",
            })


def guest_binding_retry_profile(entry, scenario, config):
    image = config.get("image")
    occupancy = config.get("occupancy")
    namespace = config.get("namespace")
    minimum = config.get("minimum")
    return (scenario == "retry" and image in ("materialized", "extents") and occupancy in (1, 2)
            and namespace in ("managed", "unmanaged") and minimum in ("quorum", "s3")
            and same_config(config, {
                "backend": "cell-group-raft", "feature": entry.split("-", 1)[0], "image": image,
                "minimum": minimum, "namespace": namespace, "occupancy": occupancy,
                "path": "sdk", "provider": "none",
            }))


def guest_sql_child_retry_profile(entry, scenario, config):
    return entry in GUEST_SQL_SYMBOLS and guest_binding_retry_profile(entry, scenario, config)


def guest_named_child_retry_profile(entry, scenario, config):
    return entry in GUEST_NAMED_SYMBOLS and guest_binding_retry_profile(entry, scenario, config)


def guest_queue_retry_profile(entry, scenario, config):
    """A packaged guest's retry cell of the Queue contract it shares with the native entry."""
    return (entry.get("native_entry") == "queue" and entry.get("language") in GUEST_QUEUE_SYMBOLS
            and guest_binding_retry_profile(entry["id"], scenario, config))


def check_observations(observation, config, binaries, revision, case, faults, development=False, *,
                       guest_archive=False, guest_sql_child=False, guest_named_child=False, guest_queue=False):
    fields(observation, "format platform source_revision case configuration binaries groups processes events",
           "physical observations")
    require(observation["platform"] == "docker" or (development and observation["platform"] == "development"),
            "Only constrained Docker observations are primitive evidence")
    require(format_one(observation["format"]) and observation["source_revision"] == revision
            and observation["case"] == case and same_config(observation["configuration"], config)
            and observation["binaries"] == {role: binary["artifact"]["sha256"] for role, binary in binaries.items()},
            "Physical observations do not match the selected source, binaries or configuration")
    processes = observation["processes"]
    groups = observation["groups"]
    require(isinstance(processes, list) and len(processes) <= 64 and isinstance(groups, list) and len(groups) <= 1024,
            "Invalid physical process/group inventory")
    if config["backend"] == "cell-group-raft":
        require(len(processes) >= 3 and len(groups) >= 2, "Missing distinct RF3 processes or group histories")
    for process in processes:
        fields(process, "id disk cgroup cpu_millis memory_bytes voter_sha256", "voter process")
        require(matches(process["id"], SHA) and text(process["disk"]) and text(process["cgroup"])
                and type(process["cpu_millis"]) is int and 0 < process["cpu_millis"] <= 1000
                and type(process["memory_bytes"]) is int and 0 < process["memory_bytes"] <= 3 * 1024**3
                and process["voter_sha256"] == binaries["voter"]["artifact"]["sha256"],
                "Unconstrained or unbound voter process")
    voters = unique([process["id"] for process in processes], "voter process")
    unique([process["disk"] for process in processes], "voter disk")
    unique([process["cgroup"] for process in processes], "voter cgroup")
    histories, source_voters = [], set()
    has_replacement = "voter-replaced" in faults
    for group in groups:
        fields(group, "history voters cells replacement" if has_replacement else "history voters cells",
               "replicated group")
        require(text(group["history"]) and type(group["cells"]) is int and group["cells"] == config["occupancy"]
                and len(unique(array(group["voters"], 3, "group voters"), "group voter")) == 3
                and set(group["voters"]) <= voters, "Invalid RF3 group/occupancy proof")
        histories.append(group["history"])
        source_voters.update(group["voters"])
    unique(histories, "group history")
    events = observation["events"]
    require(isinstance(events, list) and len(events) <= 16384, "Invalid observed fault schedule")
    seen, erased, fenced, lost_replies = set(), set(), set(), set()
    replacements, restarts = {}, {}
    suspended = set()
    leader_faults = []
    previous = 0
    for event in events:
        kind = event.get("kind") if isinstance(event, dict) else None
        require(isinstance(kind, str), "Invalid fault event kind")
        details = (" clock" if kind in CLOCK_DIRECTIONS else " kv_ttl" if kind in KV_TTL_READBACKS
                   else " redeploy" if kind == "successor-selected" else "")
        if guest_archive and kind in ("commit-reply-lost", "same-id-reconciled"):
            details = " guest_archive"
        if guest_sql_child and kind in ("commit-reply-lost", "same-id-reconciled"):
            details = " guest_sql_child"
        if guest_named_child and kind in ("commit-reply-lost", "same-id-reconciled"):
            details = " guest_named_child"
        if guest_queue and kind in ("commit-reply-lost", "same-id-reconciled"):
            details = " guest_queue"
        fields(event, "sequence kind subjects" + details, "fault event")
        require(type(event["sequence"]) is int and event["sequence"] > previous
                and matches(event["kind"], ID), "Invalid or unordered fault event")
        previous = event["sequence"]
        subjects = unique(array(event["subjects"], 1024, "fault subjects"), "fault subject")
        require(all(text(subject) for subject in subjects), "Empty fault subject")
        if kind in CLOCK_DIRECTIONS:
            check_clock_cut(event, voters)
        if event["kind"] in ("leader-killed", "voter-disk-erased", "old-writers-fenced"):
            require(subjects <= voters, "Fault targets an unobserved voter process")
        if event["kind"] == "voter-replaced":
            require(len(subjects) == 2 and subjects <= voters,
                    "Replacement must name the removed voter and joining process")
            removed, joining = event["subjects"]
            require(any(removed in group["voters"] and joining not in group["voters"] for group in groups),
                    "Replacement must remove an initial voter and add a new member of its group")
            pair = (removed, joining)
            require(pair not in replacements, "Repeated replacement fault")
            replacements[pair] = event["sequence"]
        if event["kind"] == "retained-restart":
            require(subjects and subjects <= voters, "Retained restart must name an observed voter process")
            for process in subjects:
                restarts[process] = event["sequence"]
        if event["kind"] == "process-suspended":
            require(subjects and subjects <= voters and subjects.isdisjoint(suspended),
                    "Suspension must name a running observed voter")
            suspended.update(subjects)
        if event["kind"] == "process-resumed":
            require(subjects and subjects <= suspended,
                    "Resume must name a preceding suspension of the same voter")
            suspended.difference_update(subjects)
        if event["kind"] == "voter-disk-erased":
            erased |= subjects
        if event["kind"] == "old-writers-fenced":
            fenced |= subjects
        if event["kind"] == "commit-reply-lost":
            require(subjects, "Lost reply has no operation identity")
            lost_replies.update(subjects)
        if event["kind"] == "same-id-reconciled":
            require(subjects and subjects <= lost_replies,
                    "Reconciliation must name a preceding lost reply for the same identity")
            lost_replies.difference_update(subjects)
        if event["kind"] in LEADER_FAULT_ORDER:
            leader_faults.append(event["kind"])
        if event["kind"] == "voter-replaced":
            require(subjects <= voters, "Replacement names an unobserved process")
            replacement_standby(subjects, source_voters)
        seen.add(event["kind"])
    require(faults <= seen, f"Missing physical fault observations: {sorted(faults - seen)}")
    for selected, order, _ in SCOPED_SCENARIOS.values():
        if case == selected:
            kinds = [event["kind"] for event in observation["events"]]
            require(tuple(kind for kind in kinds if kind in faults) == order,
                    "Incorrect scoped fault order or repeated observation")
            if "work-due" in faults:
                require("client-request" not in kinds[kinds.index("work-due"):kinds.index("work-resumed")],
                        "Client traffic drove idle work recovery")
            check_case_subjects(events, order)
    require(not suspended, "Observed process suspension has no matching resume")
    if has_replacement:
        witnessed = {check_replacement(group, voters, replacements, restarts) for group in groups}
        require(witnessed == set(replacements), "Replacement fault lacks matching group membership cuts")
    if "same-id-reconciled" in faults:
        require(not lost_replies, "Lost reply identities are still unreconciled")
    if set(LEADER_FAULT_ORDER) <= faults:
        require(tuple(leader_faults) == LEADER_FAULT_ORDER, "Physical leader faults ran in the wrong order")
    if "voter-disk-erased" in faults:
        require(source_voters <= erased and source_voters <= fenced,
                "Disaster observation omits source voter fence/disk erasure")


def check_case_subjects(events, order):
    cuts = [event for event in events if event["kind"] in order]
    subjects = {event["kind"]: set(event["subjects"]) for event in cuts}
    for first, last in (("bounds-refused", "fallback-absent"), ("callback-held", "callback-reentered"),
                        ("payload-missing", "admission-refused"), ("payload-acknowledged", "closure-restored"),
                        ("transaction-held", "stale-settlement-refused"), ("transaction-held", "continuation-released"),
                        ("intent-committed", "stale-result-refused"), ("work-due", "work-resumed"),
                        ("receipt-retained", "receipt-pruned"), ("obligations-pending", "obligations-resumed")):
        if first in subjects and last in subjects:
            require(subjects[first] == subjects[last], f"{last} must name the subjects of {first}")
    if "submitted-ambiguous" in subjects:
        require(subjects["submitted-ambiguous"] == subjects["same-id-reconciled"],
                "Nested reconciliation substituted an ambiguous operation")


def check_case_ledger(ledger, observations, scenario):
    """Bind the scenario's decisive event to independent state under the original identity."""
    if scenario not in SCOPED_SCENARIOS:
        return
    records = {row["identity"]: row["observed"]["outcome"] for row in ledger["records"]}
    subjects = {event["kind"]: set(event["subjects"]) for event in observations["events"]
                if event["kind"] in SCOPED_SCENARIOS[scenario][1]}
    for kind in ("bounds-refused", "provenance-refused", "admission-refused", "stale-settlement-refused",
                 "stale-result-refused", "provider-unavailable-refused", "stale-refused", "change-refused",
                 "mixed-refused", "stale-executor-refused"):
        if kind in subjects:
            require(all(records.get(identity) == "refused" for identity in subjects[kind]),
                    f"{kind} lacks a typed refusal for the same identity")
    for kind in ("work-resumed", "obligations-resumed", "closure-restored", "same-id-reconciled"):
        if kind in subjects:
            allowed = {"committed"} if kind != "same-id-reconciled" else {"committed", "observed", "refused"}
            require(all(records.get(identity) in allowed for identity in subjects[kind]),
                    f"{kind} lacks a reconciled ledger result for the same identity")
    if scenario == "closure":
        restored = [item["identity"] for item in ledger["payloads"]]
        require(len(restored) == len(set(restored)) and set(restored) == subjects["closure-restored"],
                "Restored payloads differ from acknowledged identities")


def check_ledger(ledger, entry, scenario, config, revision, case, artifacts):
    fields(ledger, "format source_revision case configuration records payloads", "state ledger")
    require(format_one(ledger["format"]) and ledger["source_revision"] == revision and ledger["case"] == case
            and same_config(ledger["configuration"], config), "State ledger provenance/configuration mismatch")
    symbols, observed_symbols, identities = set(entry["symbols"]), set(), set()
    committed = 0
    for row in array(ledger["records"], 100000, "state reconciliation records"):
        fields(row, "symbol identity expected observed proof duplicate_commits", "state reconciliation")
        symbol = row["symbol"]
        require(text(symbol) and symbol in symbols, "State ledger substitutes public operations")
        observed_symbols.add(symbol)
        require(text(row["identity"]) and row["identity"] not in identities, "Duplicate/empty operation identity")
        identities.add(row["identity"])
        expected = row["expected"]
        interrupted = isinstance(expected, dict) and expected.get("outcome") == "interrupted"
        names = "outcome result_sha256 state_sha256 error_code"
        fields(expected, f"{names} checkpoints" if interrupted else names, "expected state")
        require(expected["outcome"] in ("committed", "observed", "refused", "unresolved", "interrupted")
                and matches(expected["result_sha256"], SHA) and matches(expected["state_sha256"], SHA)
                and (expected["error_code"] is None or text(expected["error_code"]))
                and row["observed"] == expected, "State/result or unresolved outcome mismatch")
        # Python equates True and 1. Check the observed checkpoint count's type
        # as well as its equality with the independently expected count.
        require(interrupted or expected["error_code"] != "Interrupted", "Interrupted must record its partial commit")
        require(expected["outcome"] != "unresolved" or scenario not in ("retry", "leader"),
                "The scenario must settle the operation under its original identity")
        require(expected["outcome"] != "refused" or text(expected["error_code"]), "Missing typed primitive refusal")
        if symbol in entry["refusals"]:
            require(expected["outcome"] == "refused" and expected["error_code"] == entry["refusals"][symbol],
                    "Documented primitive refusal changed")
        require(type(row["duplicate_commits"]) is int and row["duplicate_commits"] == 0,
                "Duplicate committed primitive mutation")
        if interrupted:
            require(scenario == "leader" and config["backend"] == "cell-group-raft"
                    and entry["state"] == "replicated",
                    "Interruption is allowed only in a replicated Raft leader scenario")
            require(expected["error_code"] == "Interrupted"
                    and type(expected["checkpoints"]) is int and 0 < expected["checkpoints"] < 2**64
                    and type(row["observed"]["checkpoints"]) is int
                    and expected["result_sha256"] == sha(b""),
                    "Interruption must carry proven checkpoints and no final result")
        elif expected["outcome"] == "committed":
            committed += 1
        if expected["outcome"] in ("committed", "interrupted"):
            allowed = {"quorum", "s3"} if config["minimum"] == "quorum" else {config["minimum"]}
            require(text(row["proof"]) and row["proof"] in allowed,
                    "Primitive outcome lacks the required durability proof")
        else:
            require(row["proof"] in ("none", "quorum", "s3", "fleet", "bucket", "provider"), "Unknown proof kind")
    if entry["state"] == "replicated":
        require(committed > 0, "Stateful primitive has no reconciled committed operation")
    require(observed_symbols == symbols, "State ledger omits or substitutes public operations")
    payloads = ledger["payloads"]
    require(isinstance(payloads, list) and len(payloads) <= 16384, "Invalid payload evidence")
    if entry["family"] in ("payload", "filesystem", "container") and scenario in ("archive", "disaster", "closure"):
        require(payloads, "Payload recovery requires restored bytes")
    for payload in payloads:
        extra = " identity payload_proof expected_metadata_sha256 metadata" if scenario == "closure" else ""
        fields(payload, "expected_sha256 restored" + extra, "payload reconciliation")
        if scenario == "closure":
            require(text(payload["identity"]) and payload["payload_proof"] in ("s3", "provider"),
                    "Closure payload lacks an S3 or provider proof")
            artifacts.path(payload["metadata"])
            require(payload["metadata"]["sha256"] == payload["expected_metadata_sha256"],
                    "Restored payload metadata differs")
        artifacts.path(payload["restored"], allow_empty=True)
        require(payload["restored"]["sha256"] == payload["expected_sha256"], "Restored payload bytes differ")


def sql_kv_reply_record(entry, path):
    """Return the public operation which witnesses the replay for this cell."""
    if entry == NODE_STORAGE_ENTRY and path == "sdk":
        return "@cellule/sdk::Context.storage.apply", "committed"
    if entry == PYTHON_STORAGE_ENTRY and path == "sdk":
        return "cellule.Storage.apply", "committed"
    if entry == "sql-binding":
        return "cellule::sdk::sql::Database::batch", "committed"
    if entry == "kv-stateless-identity":
        return "cellule::sdk::kv::Namespace::put_text_with_identity", "committed"
    if entry == "kv-binding":
        # HTTP binding cells check the signed put in the driver, then record
        # its public readback. The SDK path retains the outer command receipt.
        if path == "sdk":
            return "cellule::sdk::kv::Namespace::put_text", "committed"
        return "cellule::sdk::kv::Namespace::get", "observed"
    return None


def check_sql_kv_reply_recovery(ledger, observations, entry, scenario, config):
    guest_sql = guest_sql_child_retry_profile(entry["id"], scenario, config)
    operation = ((GUEST_SQL_SYMBOLS[entry["id"]], "committed") if guest_sql
                 else sql_kv_reply_record(entry["id"], config["path"]))
    if operation is None or scenario not in ("retry", "leader"):
        return
    symbol, outcome = operation
    expected = ["commit-reply-lost", "same-id-reconciled"]
    if scenario == "leader":
        expected[1:1] = LEADER_FAULT_ORDER
    events = [event for event in observations["events"] if event["kind"] in expected]
    require([event["kind"] for event in events] == expected,
            "SQL/KV reply loss must precede recovery of the original operation after the scheduled faults")
    identity = events[0]["subjects"]
    require(len(identity) == 1 and events[-1]["subjects"] == identity,
            "SQL/KV replay must name one original operation")
    require(any(row["symbol"] == symbol and row["identity"] == f"{identity[0]}/{symbol}"
                and row["observed"]["outcome"] == outcome for row in ledger["records"]),
            "SQL/KV replay identity lacks its original committed write or public readback")
    if guest_sql:
        check_guest_sql_child_retry(ledger, observations, events, identity[0], symbol, config)
    if scenario == "retry" and entry["id"] in (NODE_STORAGE_ENTRY, PYTHON_STORAGE_ENTRY):
        python = entry["id"] == PYTHON_STORAGE_ENTRY
        original_symbols = ("cellule.Storage.sync", "cellule.Storage.put_json") if python else ("@cellule/sdk::Context.storage.sync",)
        for original in original_symbols:
            require(any(row["symbol"] == original and row["identity"] == f"{identity[0]}/{original}"
                        and row["observed"]["outcome"] == "committed" for row in ledger["records"]),
                    f"Guest storage replay lacks the original committed {original.rsplit('.', 1)[-1]}")
        if python:
            delete = "cellule.Storage.delete"
            require(any(row["symbol"] == delete and row["identity"].endswith(f"/{delete}")
                        and row["identity"] != f"{identity[0]}/{delete}"
                        and row["observed"]["outcome"] == "committed" for row in ledger["records"]),
                    "Python storage replay lacks the later committed delete")
        if guest_archive_retry_profile(entry["id"], scenario, config):
            check_guest_archive_retry(ledger, observations, events, identity[0], config)


def guest_child_retry_voters(observations, label):
    voters = {process["id"] for process in observations["processes"]}
    groups = observations["groups"]
    require(len(voters) == 3 and len(groups) == 2
            and all(set(group["voters"]) == voters for group in groups)
            and {group["history"].split("/", 1)[0] for group in groups} == {"probe", "sql"},
            f"{label} retry requires both exact RF3 groups")
    return voters


def guest_child_cell(named):
    # The SQL and named Fetch fixtures use different classes in the same
    # physical namespace. Recompute their public named IDs independently.
    if named:
        script, cell_class, name = "primitive-guest-storage", "StoragePeer", b"one"
        namespace = f"cells:v1:{len(script)}:{script}:{cell_class}"
    else:
        cell_class, name = "__SQLDatabase", b"guest-db"
        namespace = f"cells:v1:sql:{cell_class}"
    key = hashlib.sha256(namespace.encode()).digest()
    prefix = hmac.digest(key, name, "sha256")[:16]
    return f"{cell_class}:{(prefix + hmac.digest(key, prefix, 'sha256')[:16]).hex()}"


def guest_child_history_digest(cell, incarnation):
    # Fixture cluster and SQL namespace identifiers, using the image history
    # framing shared by materialized images and extent manifests.
    cell = cell.encode()
    return hashlib.sha256(
        b"cellule-cell-image-history-1\0" + bytes([1] * 16) + bytes([3] * 16)
        + bytes.fromhex(incarnation) + len(cell).to_bytes(4, "big") + cell
    ).digest()


def guest_child_proof_bytes(value, length):
    return (isinstance(value, list) and len(value) == length
            and all(type(byte) is int and 0 <= byte <= 255 for byte in value) and any(value))


def check_guest_child_archive_witness(witness):
    fields(witness, "covered_index covered_term cell_sequence cell_proposal archive_index archive_term "
           "membership_revision manifest_sha256 result_sha256 token_sha256 request_sha256 target_history_sha256",
           "guest S3 reply archive witness")
    require(all(type(witness[key]) is int and 0 < witness[key] < 2**64
                for key in ("covered_index", "covered_term", "cell_sequence",
                            "archive_index", "archive_term", "membership_revision"))
            and guest_child_proof_bytes(witness["cell_proposal"], 16)
            and all(guest_child_proof_bytes(witness[key], 32)
                    for key in ("manifest_sha256", "result_sha256", "token_sha256",
                                "request_sha256", "target_history_sha256"))
            and witness["membership_revision"] <= witness["archive_index"]
            and witness["covered_index"] <= witness["archive_index"]
            and witness["covered_term"] <= witness["archive_term"]
            and (witness["covered_index"] != witness["archive_index"]
                 or witness["covered_term"] == witness["archive_term"]),
            "Guest S3 reply witness does not prove an archive covering the cell decision")


def guest_child_archive_covers(cut, witness):
    return (cut["index"] >= witness["archive_index"] and cut["term"] >= witness["archive_term"]
            and cut["membership_revision"] >= witness["membership_revision"]
            and cut["cell_sequence"] >= witness["cell_sequence"]
            and (cut["cell_sequence"] != witness["cell_sequence"]
                 or cut["cell_proposal"] == witness["cell_proposal"])
            and (cut["index"] != witness["archive_index"]
                 or (cut["term"] == witness["archive_term"]
                     and cut["membership_revision"] == witness["membership_revision"]
                     and cut["manifest_sha256"] == witness["manifest_sha256"])))


def check_guest_child_archive(proof, observations, config, *, named):
    s3 = proof["s3"]
    fields(s3, "observer drop receipt restored origin_token_sha256", "guest S3 child evidence")
    dropped, receipt, restored = s3["drop"], s3["receipt"], s3["restored"]
    check_guest_child_archive_witness(dropped)
    check_guest_child_archive_witness(receipt)
    require(guest_child_proof_bytes(s3["origin_token_sha256"], 32)
            and s3["origin_token_sha256"] == receipt["token_sha256"],
            "Guest S3 origin did not authenticate the recorded target receipt")
    fields(restored, "slot history cell cell_incarnation cell_sequence cell_proposal index term membership_revision "
           "manifest_sha256 image cells client sequence result_sha256 request_sha256 target_history_sha256",
           "guest S3 restored child")
    processes = [process["id"] for process in observations["processes"]]
    require(type(restored["slot"]) is int and 0 <= restored["slot"] < len(processes)
            and s3["observer"] == processes[restored["slot"]]
            and s3["observer"] not in {proof["source"], proof["target"]}
            and (not named or s3["observer"] == proof["observer"]),
            "Guest S3 child needs an independently measured third voter")
    target = next(group for group in observations["groups"] if group["history"].startswith("sql/"))
    require(matches(restored["history"], GUEST_CHILD_GROUP) and restored["history"] == target["history"]
            and restored["cell"] == guest_child_cell(named)
            and matches(restored["cell_incarnation"], GROUP_COMPONENT)
            and restored["cell_incarnation"] != "0" * 32
            and restored["image"] == config["image"]
            and type(restored["cells"]) is int and restored["cells"] == target["cells"] == config["occupancy"],
            "Guest S3 restored child does not identify the exact target cell, group and deployment")
    require(all(type(restored[key]) is int and 0 < restored[key] < 2**64
                for key in ("index", "term", "membership_revision", "cell_sequence"))
            and restored["membership_revision"] <= restored["index"]
            and guest_child_proof_bytes(restored["cell_proposal"], 16)
            and all(guest_child_proof_bytes(restored[key], 32)
                    for key in ("manifest_sha256", "request_sha256", "target_history_sha256")),
            "Invalid guest S3 restored archive position or digest")
    require(restored["client"] == proof["client"]
            and type(restored["sequence"]) is int and restored["sequence"] == proof["sequence"]
            and restored["result_sha256"] == proof["result_sha256"]
            and all(bytes(witness["result_sha256"]).hex() == proof["result_sha256"]
                    and witness["request_sha256"] == restored["request_sha256"]
                    and witness["target_history_sha256"] == restored["target_history_sha256"]
                    for witness in (dropped, receipt))
            and bytes(restored["target_history_sha256"]) ==
            guest_child_history_digest(restored["cell"], restored["cell_incarnation"]),
            "Guest S3 archive proof does not preserve the original child identity, request and result")
    receipt_cut = {**receipt, "index": receipt["archive_index"], "term": receipt["archive_term"]}
    require(guest_child_archive_covers(receipt_cut, dropped)
            and (not named or dropped["covered_term"] == proof["target_term"])
            and receipt["covered_index"] >= dropped["covered_index"]
            and receipt["covered_term"] >= dropped["covered_term"]
            and (receipt["cell_sequence"] != dropped["cell_sequence"]
                 or (receipt["covered_index"] == dropped["covered_index"]
                     and receipt["covered_term"] == dropped["covered_term"]))
            and guest_child_archive_covers(restored, dropped)
            and (restored["index"] != receipt["archive_index"] or guest_child_archive_covers(restored, receipt)),
            "Guest S3 restored or reconciled cut does not cover the original archive and cell decision")


def check_guest_sql_child_retry(ledger, observations, events, identity, symbol, config):
    voters = guest_child_retry_voters(observations, "Guest SQL child")
    proofs = [event.get("guest_sql_child") for event in events]
    for proof in proofs:
        archive = " s3" if config["minimum"] == "s3" else ""
        fields(proof, "client sequence source target plan_sha256 result_sha256" + archive,
               "guest SQL child reply witness")
        require(matches(proof["client"], GUEST_SQL_CLIENT) and type(proof["sequence"]) is int and proof["sequence"] == 1
                and matches(proof["source"], SHA) and matches(proof["target"], SHA)
                and proof["source"] != proof["target"] and {proof["source"], proof["target"]} <= voters
                and matches(proof["plan_sha256"], SHA) and proof["plan_sha256"] != "0" * 64
                and matches(proof["result_sha256"], SHA) and proof["result_sha256"] != "0" * 64,
                "Invalid guest SQL child reply witness")
    dropped, reconciled = proofs
    require(dropped == reconciled and identity == f"named-child/{dropped['client']}/{dropped['sequence']}",
            "The original guest SQL child reply and recovered receipt do not match")
    if config["minimum"] == "s3":
        check_guest_child_archive(dropped, observations, config, named=False)
    records = ledger["records"]
    require(len(records) == 1 and records[0]["symbol"] == symbol and records[0]["identity"] == f"{identity}/{symbol}"
            and records[0]["proof"] == config["minimum"]
            and records[0]["expected"]["result_sha256"] == dropped["result_sha256"]
            and records[0]["observed"]["result_sha256"] == reconciled["result_sha256"],
            "Guest SQL child recovery lacks the exact durable result in its public-operation ledger")


def check_guest_named_child_retry(ledger, observations, entry, scenario, config):
    if not guest_named_child_retry_profile(entry["id"], scenario, config):
        return
    voters = guest_child_retry_voters(observations, "Guest named child")
    events = observations["events"]
    require([event["kind"] for event in events] == ["commit-reply-lost", "same-id-reconciled"] * 2,
            "Guest named child retry requires a separate loss and recovery for each Fetch")
    records = ledger["records"]
    final_state = sha(b'{"count":9,"writes":3}')
    require(len(records) == 2, "Guest named child retry requires two public operation records")
    accepted = []
    for index, symbol in enumerate(GUEST_NAMED_SYMBOLS[entry["id"]]):
        lost, recovered = events[index * 2:index * 2 + 2]
        for event in (lost, recovered):
            proof = event.get("guest_named_child")
            archive = " s3" if config["minimum"] == "s3" else ""
            fields(proof, "client sequence source target observer source_term target_term "
                   "plan_sha256 result_sha256" + archive, "guest named child reply witness")
            require(matches(proof["client"], GUEST_SQL_CLIENT)
                    and type(proof["sequence"]) is int and proof["sequence"] == index + 1
                    and all(matches(proof[role], SHA) for role in ("source", "target", "observer"))
                    and {proof["source"], proof["target"], proof["observer"]} == voters
                    and all(type(proof[term]) is int and proof[term] > 0 for term in ("source_term", "target_term"))
                    and all(matches(proof[digest], SHA) and proof[digest] != "0" * 64
                            for digest in ("plan_sha256", "result_sha256")),
                    "Invalid guest named child reply witness")
            identity = f"named-child/{proof['client']}/{proof['sequence']}"
            require(event["subjects"] == [identity, symbol],
                    "Guest named child reply witness must name the original identity and public Fetch symbol")
        dropped = lost["guest_named_child"]
        require(dropped == recovered["guest_named_child"],
                "Original guest named child reply and recovered receipt differ")
        if config["minimum"] == "s3":
            check_guest_child_archive(dropped, observations, config, named=True)
        matches_record = [row for row in records if row["identity"] == identity and row["symbol"] == symbol]
        result = {"outcome": "committed", "result_sha256": dropped["result_sha256"],
                  "state_sha256": final_state, "error_code": None}
        require(len(matches_record) == 1 and matches_record[0]["proof"] == config["minimum"]
                and type(matches_record[0]["duplicate_commits"]) is int and matches_record[0]["duplicate_commits"] == 0
                and matches_record[0]["expected"] == result and matches_record[0]["observed"] == result,
                "Guest named child recovery lacks the exact durable result and final peer state in its ledger")
        accepted.append(dropped)
    buffered, streamed = accepted
    stable = ("client", "source", "target", "observer", "source_term", "target_term")
    require(all(buffered[key] == streamed[key] for key in stable)
            and all(buffered[key] != streamed[key] for key in ("plan_sha256", "result_sha256")),
            "Guest named Fetches must reuse the same lane and voter terms with distinct plans and results")
    if config["minimum"] == "s3":
        first, second = (proof["s3"]["drop"] for proof in (buffered, streamed))
        require(first["request_sha256"] != second["request_sha256"]
                and first["target_history_sha256"] == second["target_history_sha256"]
                and first["cell_sequence"] < second["cell_sequence"]
                and first["covered_index"] < second["covered_index"]
                and first["archive_index"] < second["archive_index"],
                "Guest S3 named Fetches need two ordered archive decisions for the same target")


def compact_json(value):
    """The drivers' serde_json bytes: sorted keys, no spaces and raw UTF-8."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def guest_queue_messages(batches, plan, source):
    """Match the guest's batches to `plan` and return each publish's broker message ID.

    A message keeps its ID and timestamp across attempts.
    """
    require(isinstance(batches, list) and len(batches) == len(plan)
            and all(isinstance(batch, list) and len(batch) == len(steps) for batch, steps in zip(batches, plan)),
            f"Guest Queue {source} batches differ from their settlement plan")
    first = {}
    for delivery, (ident, attempts, decision) in zip(itertools.chain(*batches), itertools.chain(*plan)):
        fields(delivery, "message id attempts timestamp_ms decision", "guest Queue delivery")
        message = (delivery["message"], delivery["timestamp_ms"])
        require(delivery["id"] == ident and type(delivery["attempts"]) is int and delivery["attempts"] == attempts
                and delivery["decision"] == decision and text(message[0])
                and type(message[1]) is int and message[1] > 0 and first.setdefault(ident, message) == message,
                f"Guest Queue {source} delivery differs from its plan or changed its message identity")
    messages = {ident: message for ident, (message, _) in first.items()}
    require(len(set(messages.values())) == len(messages), f"Guest Queue {source} deliveries reuse a message ID")
    return messages


def check_guest_dead_letters(copies, source, messages):
    """Each exhausted publish arrives once under its original ID, payload and source provenance."""
    require(isinstance(copies, list) and len(copies) == len(messages), f"{source} dead-lettered other messages")
    transfers = set()
    for ident, message in messages.items():
        found = [copy for copy in copies if isinstance(copy, dict) and copy.get("id") == message]
        copy = found[0] if len(found) == 1 else {}
        provenance = copy.get("provenance")
        transfer = provenance.get("transferId") if isinstance(provenance, dict) else None
        payload = compact_json({"id": ident, "settle": "retry"})
        expected = {"id": message, "bodyBase64": base64.b64encode(payload).decode(), "contentType": "json",
                    "size": len(payload), "attempts": 0, "state": "visible", "transferTarget": None,
                    "deadLetterSource": source,
                    "provenance": {"sourceQueue": source, "transferId": transfer, "kind": None, "targetQueue": None}}
        require(set(expected) <= set(copy) and {key: copy[key] for key in expected} == expected
                and type(copy["size"]) is int and type(copy["attempts"]) is int
                and text(transfer) and transfer not in transfers,
                f"The dead letter of {ident} lost its original identity, payload or provenance")
        transfers.add(transfer)


def check_guest_queue_retry(ledger, observations, entry, scenario, config):
    """Bind a guest's lost publish to its exact send receipt and both brokers' settlement.

    Two voters read the original send's stored receipt without a new command.
    The pinned source and dead-letter peeks must match the guest's deliveries.
    """
    if not guest_queue_retry_profile(entry, scenario, config):
        return
    voters = {process["id"] for process in observations["processes"]}
    require(len(voters) == 3 and all(set(group["voters"]) == voters for group in observations["groups"]),
            "Guest Queue retry requires every group on the same three voters")
    events = observations["events"]
    require([event["kind"] for event in events] == ["commit-reply-lost", "same-id-reconciled"],
            "Guest Queue retry requires one lost publish reply and its reconciliation")
    lost, reconciled = (event["guest_queue"] for event in events)
    fields(lost, "observer receipt", "guest Queue reply witness")
    fields(reconciled, "observer receipt settlement", "guest Queue reconciliation")
    receipt = lost["receipt"]
    fields(receipt, "client sequence source_incarnation target_incarnation minimum result_sha256 reply",
           "guest Queue send receipt")
    reply = receipt["reply"]
    fields(reply, "backlogCount backlogBytes oldestMessageTimestamp", "guest Queue send reply")
    original = compact_json({"id": "original", "settle": "ack"})
    # The original publish is the only message in its fresh queue.
    require(matches(receipt["client"], GUEST_SQL_CLIENT) and type(receipt["sequence"]) is int
            and receipt["sequence"] == 1 and receipt["minimum"] == config["minimum"]
            and all(matches(receipt[key], GROUP_COMPONENT) for key in ("source_incarnation", "target_incarnation"))
            and matches(receipt["result_sha256"], SHA) and receipt["result_sha256"] != "0" * 64
            and all(type(value) is int and value > 0 for value in reply.values())
            and [reply["backlogCount"], reply["backlogBytes"]] == [1, len(original)],
            "Invalid guest Queue send receipt")
    observers = [lost["observer"], reconciled["observer"]]
    require(reconciled["receipt"] == receipt and all(matches(observer, SHA) for observer in observers)
            and len(set(observers)) == 2 and set(observers) <= voters,
            "Two voters must read the same original guest Queue send receipt")
    identity = f"queue-send/{receipt['client']}/1"
    require(all(event["subjects"] == [identity] for event in events),
            "Guest Queue reply loss and recovery must name the original send")
    settlement = reconciled["settlement"]
    fields(settlement, "deliveries queues", "guest Queue settlement")
    deliveries, queues = settlement["deliveries"], settlement["queues"]
    sources = list(GUEST_QUEUES)[:config["occupancy"]]
    fields(deliveries, " ".join(sources), "guest Queue deliveries")
    fields(queues, " ".join(name for source, (dead, _) in GUEST_QUEUES.items() for name in (source, dead)),
           "guest Queue broker peeks")
    for source, (dead, plan) in GUEST_QUEUES.items():
        if source not in sources:
            require(queues[source] is None and queues[dead] is None,
                    "A single-cell guest Queue run created the neighbor queues")
            continue
        messages = guest_queue_messages(deliveries[source], plan, source)
        final = {ident: decision for ident, _, decision in itertools.chain(*plan)}
        require(queues[source] == [], f"Guest Queue {source} kept a settled message")
        check_guest_dead_letters(queues[dead], source, {ident: messages[ident] for ident, decision in final.items()
                                                        if decision.startswith("retry")})
    symbols = GUEST_QUEUE_SYMBOLS[entry["language"]]
    require(set(symbols) == set(entry["symbols"]) and len(ledger["records"]) == len(symbols),
            "Guest Queue ledger must record each public symbol once")
    published = sha(compact_json([{"id": ident, "settle": settle} for ident, settle in GUEST_QUEUE_PUBLISHED]))
    settled = list(itertools.chain(*deliveries[sources[0]]))
    for symbol, decisions in symbols.items():
        if decisions:
            name, proof = f"queue-settlement/{sources[0]}/{symbol}", "none"
            selected = [delivery for delivery in settled if delivery["decision"] in decisions]
            result = {"outcome": "observed", "result_sha256": sha(compact_json(selected)),
                      "state_sha256": sha(compact_json(queues)), "error_code": None}
        else:
            name, proof = f"{identity}/{symbol}", config["minimum"]
            result = {"outcome": "committed", "result_sha256": receipt["result_sha256"],
                      "state_sha256": published, "error_code": None}
        rows = [row for row in ledger["records"] if row["symbol"] == symbol]
        require(len(rows) == 1 and rows[0]["identity"] == name and rows[0]["proof"] == proof
                and rows[0]["expected"] == result and rows[0]["observed"] == result,
                f"Guest Queue ledger does not bind {symbol} to the send receipt or the settlement")


def check_guest_archive_retry(ledger, observations, events, identity, config):
    require(identity == "cells/one/original", "Guest archive retry must name the original named-cell write")
    groups = observations["groups"]
    processes = [process["id"] for process in observations["processes"]]
    primary = [group for group in groups if group["history"].startswith("probe/")]
    require(len(groups) == 2 and len(processes) == 3 and len(primary) == 1
            and all(group["voters"] == processes for group in groups)
            and any(group["history"].startswith("sql/") for group in groups),
            "Guest archive retry requires both exact RF3 histories")
    archive_cuts = []
    observers = set()
    if config["feature"] == "python":
        original_symbols = ("cellule.Storage.apply", "cellule.Storage.sync", "cellule.Storage.put_json")
        later_symbols = ("cellule.Storage.delete",)
    else:
        original_symbols = later_symbols = ("@cellule/sdk::Context.storage.apply", "@cellule/sdk::Context.storage.sync")
    phases = (("original", identity, 2, 1, original_symbols),
              ("later", "cells/one/next", 6, 2, later_symbols))
    for event, (stage, operation, count, writes, symbols) in zip(events, phases, strict=True):
        proof = event["guest_archive"]
        fields(proof, "observer operation cut", "guest archive event")
        cut = proof["cut"]
        fields(cut, "slot stage cell group incarnation index term membership_revision cut_sha256 image cells count writes",
               "guest archive cut")
        require(type(cut["slot"]) is int and 0 <= cut["slot"] < len(processes)
                and proof["observer"] == processes[cut["slot"]] and proof["observer"] not in observers,
                "Guest archive stages require independently observed voters")
        observers.add(proof["observer"])
        require(proof["operation"] == operation and cut["stage"] == stage
                and cut["image"] == config["image"]
                and type(cut["cells"]) is int and cut["cells"] == config["occupancy"]
                and type(cut["count"]) is int and cut["count"] == count
                and type(cut["writes"]) is int and cut["writes"] == writes,
                "Guest archive cut has the wrong stage, deployment or logical state")
        require(matches(cut["cell"], GUEST_ARCHIVE_CELL)
                and matches(cut["group"], GROUP_COMPONENT) and matches(cut["incarnation"], GROUP_COMPONENT)
                and primary[0]["history"] == f'probe/{cut["group"]}/{cut["incarnation"]}'
                and matches(cut["cut_sha256"], SHA) and cut["cut_sha256"] != "0" * 64
                and all(type(cut[key]) is int and 0 < cut[key] < 2**64
                        for key in ("index", "term", "membership_revision"))
                and cut["membership_revision"] <= cut["index"],
                "Guest archive cut does not bind the selected physical history")
        archive_cuts.append(cut)
        digest = sha(json.dumps({"count": count, "writes": writes}, separators=(",", ":")).encode())
        for symbol in symbols:
            rows = [row for row in ledger["records"] if row["identity"] == f"{operation}/{symbol}"]
            require(len(rows) == 1 and rows[0]["symbol"] == symbol and rows[0]["proof"] == "s3"
                    and rows[0]["observed"]["outcome"] == "committed"
                    and rows[0]["observed"]["result_sha256"] == digest,
                    f"Guest archive cut lacks its matching public {symbol.rsplit('.', 1)[-1]} result")
    original, later = archive_cuts
    require(original["cell"] == later["cell"] and original["index"] < later["index"]
            and original["term"] <= later["term"] and original["membership_revision"] == later["membership_revision"]
            and original["cut_sha256"] != later["cut_sha256"],
            "Guest archive cuts must be distinct and ordered for the same named cell")


def check_held_sql_child(ledger, observations, entry, scenario, config):
    if (entry["id"], scenario, config["path"]) != ("sql-binding", "leader", "sdk"):
        return
    interrupted = [row for row in ledger["records"] if row["expected"]["outcome"] == "interrupted"]
    require(len(interrupted) == 1, "SQL leader scenario needs one interrupted parent")
    parent = interrupted[0]
    require(parent["symbol"] == "cellule::sdk::sql::PreparedStatement::run"
            and parent["expected"]["checkpoints"] == 2
            and parent["expected"]["state_sha256"] == sha(b"1"),
            "Interrupted parent must retain the combined prepare/open and arm checkpoints plus one dependent SQL commit")
    required = ["dependent-commit-observed", "leader-killed", "parent-interrupted"]
    events = [event for event in observations["events"] if event["kind"] in required]
    require([event["kind"] for event in events] == required
            and events[0]["subjects"] == events[2]["subjects"] == [parent["identity"]],
            "SQL owner loss must fall between the child's commit and the same parent interruption")


def check_kv_operator_recovery(ledger, observations, entry, scenario, config):
    if (entry["id"], config["path"]) != ("kv-operator-revisions", "admin") or scenario not in ("retry", "leader"):
        return
    if scenario == "retry":
        expected = ["commit-reply-lost", "kv-edit-reply-lost", "kv-edit-receipt-replayed",
                    "kv-edit-conflict-refused", "kv-revision-recovered", "same-id-reconciled"]
    else:
        expected = ["kv-edit-reply-lost", "leader-killed", "retained-restart",
                    "kv-edit-receipt-replayed", "kv-revision-recovered"]
    events = [event for event in observations["events"] if event["kind"] in expected]
    require([event["kind"] for event in events] == expected, "Missing or unordered KV operator recovery evidence")
    subjects = {event["kind"]: event["subjects"] for event in events}
    cuts = [subjects["kv-edit-reply-lost"], subjects["kv-revision-recovered"]]
    require(all(len(subjects) == 1 for subjects in cuts), "KV edit cuts must each identify one value")
    original, recovered = (subjects[0].split("/", 1) for subjects in cuts)
    revision = original[0]
    require(re.fullmatch(r"cg1:[0-9a-f]{64}:[1-9][0-9]*", revision) and recovered[0] == revision,
            "KV operator recovery must preserve the original qualified revision")
    expected_value = f"{KV_OPERATOR_VALUE_BYTES}/{sha(b'v' * KV_OPERATOR_VALUE_BYTES)}"
    require(original[1:] == recovered[1:] == [expected_value],
            "KV operator recovery must preserve the expected external value bytes")
    require(subjects["kv-edit-receipt-replayed"] == cuts[0], "KV operator recovery must replay the original receipt")
    records = [row for row in ledger["records"] if row["symbol"] == "cellule::sdk::kv::EditIdentity"]
    require(len(records) == 1 and records[0]["expected"]["outcome"] == "committed",
            "Recovered KV revision lacks a committed edit in its original ledger")
    identity = records[0]["identity"]
    history = revision.split(":")[1]
    require(re.fullmatch(rf"kv-edit/{history}/[0-9a-f]{{24}}/[1-9][0-9]*/{re.escape(revision)}", identity),
            "KV operator identity must bind the signed request to its committed revision")
    if scenario == "retry":
        require(subjects["commit-reply-lost"] == subjects["same-id-reconciled"]
                == subjects["kv-edit-conflict-refused"] == [identity],
                "KV operator retry must replay the original signed edit and refuse changed input under it")


def check_kv_retained_readback(ledger, observations, entry, scenario):
    if (entry["id"], scenario) != ("kv-binding", "leader"):
        return
    events = [event for event in observations["events"]
              if event["kind"] in {"retained-restart", "kv-retained-readback"}]
    require([event["kind"] for event in events] == ["retained-restart", "kv-retained-readback"]
            and len(events[0]["subjects"]) == 1 and events[0]["subjects"] == events[1]["subjects"],
            "KV readback must use the retained replacement process after restart")

    namespace = "cellule::sdk::kv::Namespace::"
    counts = {namespace + name: count for name, count in (
        ("get", 3), ("get_with_metadata", 1), ("get_many", 1),
        ("get_many_with_metadata", 1), ("list", 1),
    )}
    before, after = Counter(), Counter()
    for row in ledger["records"]:
        result = row["observed"]
        if row["symbol"] in counts and result["outcome"] == "observed":
            key = row["symbol"], result["result_sha256"], result["state_sha256"]
            target = after if row["identity"].startswith("retained/") else before
            target[key] += 1
    observed = Counter()
    for (symbol, _, _), count in after.items():
        observed[symbol] += count
    require(observed == counts and not (after - before),
            "KV retained reads must match the original values, metadata and continued page")
    streamed = bytes([165]) * (1024 * 1024 + 37)
    stream_sha = sha(json.dumps({"bytes": len(streamed), "sha256": sha(streamed)},
                                separators=(",", ":")).encode())
    require(after[(namespace + "get", stream_sha, stream_sha)] == 1,
            "KV retained readback is missing the original external stream bytes")


def kv_ttl_phase_events(events):
    schedule = ("clock-leader-changed", "timer-recovered", "kv-ttl-absent",
                "kv-ttl-rearmed", "kv-ttl-survived")
    phases = [event for event in events if event["kind"] in schedule]
    require(tuple(event["kind"] for event in phases) == schedule,
            "Missing or unordered KV TTL recovery evidence")
    return phases


def kv_ttl_clock_windows(events, phases):
    for kind, start, end in (("clock-backward", phases[1], phases[2]),
                             ("clock-forward", phases[3], phases[4])):
        cuts = [event for event in events if event["kind"] in CLOCK_DIRECTIONS
                and start["sequence"] < event["sequence"] < end["sequence"]]
        yield kind, cuts, end


def check_committed_kv_expiry(committed, cut, old_expiry, path, history):
    fields(committed, "history prior_index observed_wall_ms observed_mono_ms witness", "committed KV expiry")
    require(committed["history"] == history, "KV expiry witness changed the original group history")
    witness = committed["witness"]
    fields(witness, "index term cutoff_ms rows", "KV expiry witness")
    before_wall, before_mono = committed["observed_wall_ms"], committed["observed_mono_ms"]
    require(all(type(value) is int for value in (
                committed["prior_index"], witness["index"], witness["term"], before_wall, before_mono))
            and 0 < committed["prior_index"] < witness["index"]
            and witness["term"] > 0
            and old_expiry <= before_wall
            and 0 <= before_mono <= cut["mono_before_ms"]
            and abs((cut["wall_before_ms"] - before_wall)
                    - (cut["mono_before_ms"] - before_mono)) <= 30
            and 0 < cut["offset_before_ms"] - cut["offset_after_ms"] <= 5500,
            "KV expiry witness must precede the bounded rewind on the same clock and advance the group")
    cutoff, rows = witness["cutoff_ms"], witness["rows"]
    require(cutoff is None or (type(cutoff) is int and 0 <= cutoff <= before_wall),
            "Invalid committed KV expiry cutoff")
    paths = ("sdk", "native", "axum")
    require(isinstance(rows, list) and len(rows) == len(paths) and path in paths,
            "KV expiry witness must cover every public path")
    for surface, row in zip(paths, rows):
        if row == "absent":
            continue
        require(isinstance(row, dict) and set(row) == {"expires_at"}
                and type(row["expires_at"]) is int
                and cutoff is not None and 0 < row["expires_at"] <= cutoff,
                "KV expiry witness includes a key that survived its committed cutoff")
        if surface == path:
            require(old_expiry <= row["expires_at"] < old_expiry + 1000,
                    "KV expiry witness changed the original key deadline")


def check_kv_clock_recovery(ledger, observations, entry, scenario, config):
    if (entry["id"], scenario, config["backend"]) != ("kv-binding", "clock", "cell-group-raft"):
        return
    events = observations["events"]
    phases = kv_ttl_phase_events(events)
    groups = [group for group in observations["groups"] if group["history"].startswith("kv/")]
    require(len(groups) == 1, "KV clock recovery must identify its source history")
    voters = set(groups[0]["voters"])
    leaders = phases[0]["subjects"]
    require(len(leaders) == len(set(leaders)) == 2 and set(leaders) <= voters
            and phases[1]["subjects"] == leaders[1:],
            "KV timer must recover on the successor of its original group")
    key = f"case30/clock/{config['path']}"
    require(all(event["subjects"] == [key] for event in phases[2:]),
            "KV clock recovery changed the original key")
    successor = leaders[1]
    readbacks = []
    for kind, cuts, end in kv_ttl_clock_windows(events, phases):
        changed = [event["subjects"][0] for event in cuts]
        require(len(changed) == len(voters) and set(changed) == voters
                and all(event["kind"] == kind for event in cuts),
                "KV TTL recovery requires measured clock changes on all voters in the expected direction")
        require(len({event["clock"]["offset_after_ms"] for event in cuts}) == 1,
                "KV TTL recovery requires one common offset for every voter in each cut")
        cut = next(event["clock"] for event in cuts if event["subjects"] == [successor])
        sample = end.get("kv_ttl")
        fields(sample, "voter wall_before_ms wall_after_ms mono_before_ms mono_after_ms "
               "old_expiry_floor_ms new_expiry_floor_ms committed_expiry", "KV TTL readback")
        require(sample["voter"] == successor
                and all(type(sample[name]) is int for name in (
                    "wall_before_ms", "wall_after_ms", "mono_before_ms", "mono_after_ms", "old_expiry_floor_ms"))
                and 0 < sample["old_expiry_floor_ms"] and sample["old_expiry_floor_ms"] % 1000 == 0
                and cut["mono_after_ms"] <= sample["mono_before_ms"] <= sample["mono_after_ms"]
                and all(sample[f"wall_{bound}_ms"] > 0
                        and abs((sample[f"wall_{bound}_ms"] - cut["wall_after_ms"])
                                - (sample[f"mono_{bound}_ms"] - cut["mono_after_ms"])) <= 30
                        for bound in ("before", "after")),
                "KV TTL readback must sample the successor around the read after its measured clock change")
        if kind == "clock-backward":
            check_committed_kv_expiry(sample["committed_expiry"], cut,
                                      sample["old_expiry_floor_ms"], config["path"], groups[0]["history"])
        else:
            require(sample["committed_expiry"] is None,
                    "The rearmed KV readback cannot reuse the original expiry witness")
        if readbacks:
            require(readbacks[-1]["mono_after_ms"] <= cut["mono_before_ms"],
                    "KV absent readback must precede the successor's second clock change")
        readbacks.append(sample)

    offsets = dict.fromkeys(voters, 0)
    for event in events:
        if event["kind"] in CLOCK_DIRECTIONS:
            voter, = event["subjects"]
            cut = event["clock"]
            require(voter in offsets and offsets[voter] == cut["offset_before_ms"],
                    "KV TTL clock cut does not continue the voter's prior offset")
            offsets[voter] = cut["offset_after_ms"]

    absent, survived = readbacks
    old_expiry = absent["old_expiry_floor_ms"]
    new_expiry = survived["new_expiry_floor_ms"]
    require(absent["new_expiry_floor_ms"] is None
            and max(absent["wall_before_ms"], absent["wall_after_ms"]) < old_expiry
            and old_expiry == survived["old_expiry_floor_ms"],
            "KV absent readback must precede the original expiry and retain its deadline")
    require(type(new_expiry) is int and new_expiry % 1000 == 0
            and all(old_expiry + 1000 <= survived[f"wall_{bound}_ms"] < new_expiry
                    for bound in ("before", "after")),
            "KV rearmed readback must fall after the old expiry and before the new expiry")

    symbol = "cellule::sdk::kv::Namespace::get"
    rows = {row["identity"]: row["observed"] for row in ledger["records"] if row["symbol"] == symbol}
    expired = rows.get(f"{key}/{symbol}", {})
    require(expired.get("outcome") == "observed"
            and expired["result_sha256"] == expired["state_sha256"] == sha(b"null"),
            "KV expiry lacks its absent readback during the rewind")
    for prefix, value, expiry in (("original", '{"title":"durable"}', old_expiry),
                                  ("rearmed", "rearmed", new_expiry)):
        row = rows.get(f"{prefix}/{key}/{symbol}", {})
        result = {"text": value}
        listed = {"name": key, "expiration": expiry // 1000, "metadata": {"path": config["path"], "value": value}}
        state = {"value": result, "list": {"keys": [listed], "list_complete": True, "cursor": None,
                                           "cache_status": None}}
        require(row.get("outcome") == "observed"
                and row["result_sha256"] == sha(json.dumps(result, separators=(",", ":")).encode())
                and row["state_sha256"] == sha(json.dumps(state, sort_keys=True, separators=(",", ":")).encode()),
                f"KV TTL readback lacks the {prefix} value, metadata or reported expiry")


def check_queue_groups(observations, entry, scenario, config):
    # A guest Queue entry shares the native Queue contract and its groups.
    if (entry.get("native_entry", entry["id"]) != "queue" or scenario not in {"retry", "clock"}
            or config["backend"] != "cell-group-raft"):
        return
    groups = [group["history"].split("/") for group in observations["groups"]]
    require(len(groups) == 3 and all(len(group) == 3 and all(group) for group in groups)
            and {group[0] for group in groups} == {"probe", "queue", "dlq"}
            and len({group[1] for group in groups}) == 3,
            "Queue coverage needs separate probe, source and dead-letter histories")


def check_queue_owner_loss(ledger, observations, entry, scenario, config):
    if (entry["id"], scenario, config["backend"]) != ("queue", "retry", "cell-group-raft"):
        return
    kinds = {"queue-crash-lease", "leader-killed", "queue-crash-recovered",
             "queue-crash-successor", "retained-restart"}
    sdk = config["path"] == "sdk"
    events = [event for event in observations["events"] if event["kind"] in kinds]
    expected = ["leader-killed", "queue-crash-successor", "retained-restart"]
    if sdk:
        expected = ["queue-crash-lease"] * 2 + expected[:1] + ["queue-crash-recovered"] * 2 + expected[1:]
    require([event["kind"] for event in events] == expected and all(len(event["subjects"]) == 1 for event in events),
            "Missing or unordered Queue owner loss evidence")
    subjects = {}
    for event in events:
        subjects.setdefault(event["kind"], []).extend(event["subjects"])
    queue = next(group for group in observations["groups"] if group["history"].startswith("queue/"))
    owner, = subjects["leader-killed"]
    successor, = subjects["queue-crash-successor"]
    require(owner != successor and {owner, successor} <= set(queue["voters"])
            and subjects["retained-restart"] == [owner],
            "Queue recovery must name a distinct successor and restart the original owner")
    if not sdk:
        return
    original = subjects["queue-crash-lease"]
    require(len(set(original)) == 2 and subjects["queue-crash-recovered"] == original,
            "Queue recovery lost, duplicated or substituted an original batch member")
    for message, action, result in zip(original, ("ack", "retry"), ("acknowledged", "dead-lettered")):
        symbol = f"cellule::sdk::queue::Message::{action}"
        state = (f'{{"attempts":2,"generation":2,"settlement":"{result}","stale_refused":true}}').encode()
        records = [row for row in ledger["records"] if row["identity"] == f"crash-batch/{message}/{symbol}"]
        require(len(records) == 1 and records[0]["symbol"] == symbol
                and records[0]["observed"]["outcome"] == "observed"
                and records[0]["observed"]["state_sha256"] == sha(state),
                "Queue batch member lacks its successor settlement")

# Cases 2 and 5 share the activity transaction in the events deployment.
ACTIVITY_ENTRIES = {"cell-event-log", "cell-kv-sql", "cell-storage"}
ACTIVITY_WRITES = {"cellule::sdk::event_log::EventLog::append", "cellule::sdk::cell_storage::Kv::put_json",
                   "cellule::sdk::cell_storage::Sql::execute", "cellule::sdk::Storage::put_many_json",
                   "cellule::sdk::Storage::sql", "cellule::sdk::Storage::put_clone",
                   "cellule::sdk::Storage::put_many_clone", "cellule::sdk::Storage::put_stored_clone",
                   "cellule::sdk::Storage::put_many_stored_clone"}
ACTIVITY_REFUSALS = {"cellule::sdk::storage::SqlCursorRefusal": "CountLimit",
                     "cellule::sdk::event_log::Error": "CursorExpired",
                     "cellule::sdk::cell_storage::Error": "ReadOnly",
                     "cellule::sdk::TransactionStorage::fs": "CapabilityMissing"}
EVENT_REPLAYS = {"cell-queue": "cellule::sdk::cell_queue::CellQueue::enqueue_at",
                 "outbox-inbox": "cellule::sdk::CommandContext::emit",
                 "cell-event-log": "cellule::sdk::event_log::EventLog::append",
                 "cell-kv-sql": "cellule::sdk::cell_storage::Kv::put_json",
                 "cell-storage": "cellule::sdk::Storage::put_many_json",
                 "event-stream": "cellule::sdk::event_stream::Subscription::ack"}
STREAM_SUCCESSOR = "cellule::sdk::Registry::raft_event_stream_successor"
STREAM_RESOURCE = re.compile(r"[0-9a-f]{32}")


def check_event_retry(ledger, observations, entry, scenario, config):
    """The probe sources its own stream and catalog groups, and one command
    lost its committed reply and replayed under its original identity."""
    symbol = EVENT_REPLAYS.get(entry["id"])
    if symbol is None or (scenario, config["backend"]) != ("retry", "cell-group-raft"):
        return
    groups = [group["history"].split("/") for group in observations["groups"]]
    require(len(groups) == 3 and all(len(group) == 3 and all(group) for group in groups)
            and {group[0] for group in groups} == {"probe", "events", "catalog"}
            and len({group[1] for group in groups}) == 3,
            "Event coverage needs separate probe, stream and catalog histories")
    expected = ["commit-reply-lost", "same-id-reconciled"]
    events = [event for event in observations["events"] if event["kind"] in expected]
    require([event["kind"] for event in events] == expected
            and len(events[0]["subjects"]) == 1 and events[1]["subjects"] == events[0]["subjects"],
            "A lost reply must precede the replay of one original command")
    require(any(row["symbol"] == symbol and row["identity"] == f'{events[0]["subjects"][0]}/{symbol}'
                and row["observed"]["outcome"] == "committed" for row in ledger["records"]),
            "Replay identity lacks its original committed command")
    if entry["id"] in ACTIVITY_ENTRIES:
        check_log_window(ledger["records"], entry, events[0]["subjects"][0], config)
    elif entry["id"] == "cell-queue":
        check_cell_queue_replay(ledger["records"], entry, events[0]["subjects"][0], config)


def check_cell_queue_replay(records, entry, command, config):
    """Bind the replayed command to its ack, exhausted retry, redrive and drained successor."""
    path = config["path"]
    require(path in {"sdk", "native", "axum"} and matches(command, re.compile(r"[0-9a-f]{32}:1")),
            "Invalid cell queue command or path")
    completed = [command, [1, 2, 1, 1], command]
    state = [completed, [0, 0, 0], completed if config["occupancy"] == 2 else None]
    receipt = sha(json.dumps([command, path], separators=(",", ":")).encode())
    digest = sha(json.dumps(state, separators=(",", ":")).encode())
    writes = {"enqueue", "enqueue_at", "enqueue_json", "ack", "pop", "retry", "redrive",
              "dead_letter", "discard_dead_letter"}
    require(len(records) == len(entry["symbols"]) and {row["symbol"] for row in records} == set(entry["symbols"]),
            "Incomplete cell queue reconciliation")
    for row in records:
        symbol = row["symbol"]
        kind = "committed" if symbol.rsplit("::", 1)[-1] in writes else "observed"
        expected = {"outcome": kind, "result_sha256": receipt, "state_sha256": digest, "error_code": None}
        require(row["identity"] == f"{command}/{symbol}" and row["observed"] == expected
                and row["proof"] == config["minimum"], "Wrong cell queue delivery sequence, proof or receipt")


def check_log_window(records, entry, command, config):
    """Rebuild the three callers' exact receipt and independently read window."""
    path = config["path"]
    positions = {"sdk": 4, "native": 5, "axum": 6}
    require(path in positions and matches(command, re.compile(r"[0-9a-f]{32}:1")), "Invalid log append identity")
    marker = [command, positions[path], f"lost-{path}"]
    # A two-record window at sequence six no longer holds the SDK append.
    # All three saved cursors point before position four and must expire.
    other = {"sdk": "native", "native": "axum", "axum": "sdk"}[path]
    sibling = [command, positions[path] - 3, f"lost-{other}"] if config["occupancy"] == 2 else None
    # Bind both the KV marker and the separately queried SQL row.
    window = [marker, marker, sibling, [[5, "lost-native"], [6, "lost-axum"]], 5, None]
    if entry["id"] == "cell-storage":
        # The raw SQL projection must match all five separately read KV copies.
        window.append(marker)
    state = sha(json.dumps(window, separators=(",", ":")).encode())
    receipt = sha(json.dumps(marker, separators=(",", ":")).encode())
    require(len(records) == len(entry["symbols"]) and {row["symbol"] for row in records} == set(entry["symbols"]),
            "Incomplete log reconciliation")
    for row in records:
        symbol = row["symbol"]
        code = ACTIVITY_REFUSALS.get(symbol)
        kind = "committed" if symbol in ACTIVITY_WRITES else "refused" if code else "observed"
        expected = {"outcome": kind, "result_sha256": sha(b"5") if code == "CursorExpired" else receipt,
                    "state_sha256": state, "error_code": code}
        require(row["identity"] == f"{command}/{symbol}" and row["observed"] == expected
                and row["proof"] == config["minimum"], "Incorrect retained log window, cursor floor or replay receipt")


def check_stream_successor(ledger, observations, entry, scenario, config):
    """After the replay every stream voter restarted onto the declared
    successor, activated it under the class schemas admitted before the
    restart, and the path then served the successor."""
    if (entry["id"], scenario, config["backend"]) != ("event-stream", "retry", "cell-group-raft"):
        return
    kinds = [event["kind"] for event in observations["events"]]
    require(kinds.count("successor-selected") == 1 and "same-id-reconciled" in kinds
            and kinds.index("successor-selected") > kinds.index("same-id-reconciled"),
            "Stream recovery needs one successor redeploy after the replay")
    event = observations["events"][kinds.index("successor-selected")]
    cut = event["redeploy"]
    fields(cut, "selection stopped_ns started_ns ready_ns retired selected admitted voters", "successor redeploy")
    times = [cut[name] for name in ("stopped_ns", "started_ns", "ready_ns")]
    require(cut["selection"] == "successor" and all(type(time) is int for time in times)
            and 0 < times[0] < times[1] < times[2]
            and matches(cut["retired"], STREAM_RESOURCE) and matches(cut["selected"], STREAM_RESOURCE)
            and cut["retired"] != cut["selected"],
            "Invalid successor redeploy cut")
    admitted = cut["admitted"]
    require(isinstance(admitted, dict) and set(admitted) == {"probe", "events", "catalog"}
            and all(matches(digest, SHA) for digest in admitted.values()),
            "Successor redeploy lacks the class schemas admitted before it")
    stream = next(group for group in observations["groups"] if group["history"].startswith("events/"))
    voters = array(cut["voters"], 3, "redeployed voters")
    for voter in voters:
        fields(voter, "process resource state schemas", "redeployed voter")
        require(voter["resource"] == cut["selected"] and voter["state"] == "active"
                and voter["schemas"] == admitted,
                "A redeployed voter did not activate the successor under its admitted schemas")
    require(len(voters) == 3 and event["subjects"] == [voter["process"] for voter in voters]
            and set(event["subjects"]) == set(stream["voters"]),
            "Successor redeploy must restart every stream voter")
    require(any(row["symbol"] == STREAM_SUCCESSOR and row["identity"] == f"successor-admin/{STREAM_SUCCESSOR}"
                and row["observed"]["outcome"] == "observed" for row in ledger["records"]),
            "Stream recovery lacks the successor's observation")


def check_stream_append_reply_loss(ledger, observations, entry, scenario, config):
    """The sdk cell's stream append lost its committed reply, and the source
    reconciled it through the original receipt instead of appending again. The
    append is internal to the source and stream cells, so one path proves it."""
    if (entry["id"], scenario, config["backend"]) != ("outbox-inbox", "retry", "cell-group-raft"):
        return
    kinds = ["stream-append-reply-lost", "stream-append-receipt-replayed"]
    events = [event for event in observations["events"] if event["kind"] in kinds]
    if config["path"] != "sdk":
        require(not events, "Only the sdk outbox cell cuts a stream append reply")
        return
    require([event["kind"] for event in events] == kinds
            and len(events[0]["subjects"]) == 1 and events[1]["subjects"] == events[0]["subjects"],
            "A lost stream append reply must precede the replay of its original receipt")
    subject = events[0]["subjects"][0]
    # A source binding client is "RCB1" and 12 digest bytes; the sequence follows.
    require(re.fullmatch(r"52434231[0-9a-f]{24}:[1-9][0-9]*", subject),
            "A stream append cut must name its binding command")
    symbol = "cellule::sdk::Storage::emit"
    require(any(row["symbol"] == symbol and row["identity"] == f"{subject}/{symbol}"
                and row["observed"]["outcome"] == "committed" for row in ledger["records"]),
            "A replayed stream append lacks its committed note")


def check_queue_clock(ledger, observations, entry, scenario, config):
    if (entry["id"], scenario, config["backend"]) != ("queue", "clock", "cell-group-raft"):
        return
    kinds = {"queue-delayed-delivered", "clock-leader-changed", "timer-recovered"}
    sdk = config["path"] == "sdk"
    if sdk:
        kinds |= {"queue-lease-observed", "queue-lease-recovered"}
    events = [event for event in observations["events"] if event["kind"] in kinds]
    expected = ["clock-leader-changed", "queue-delayed-delivered", "timer-recovered"]
    if sdk:
        expected.insert(0, "queue-lease-observed")
        expected.insert(-1, "queue-lease-recovered")
    require([event["kind"] for event in events] == expected, "Missing or unordered Queue timer evidence")
    subjects = {event["kind"]: event["subjects"] for event in events}
    leaders = subjects["clock-leader-changed"]
    queue = next(group for group in observations["groups"] if group["history"].startswith("queue/"))
    require(len(leaders) == 2 and len(set(leaders)) == 2 and set(leaders) <= set(queue["voters"])
            and subjects["timer-recovered"] == leaders[1:],
            "Queue timers must recover under the successor of the original source group")

    def bind(event, prefix, symbol, state):
        ids = subjects[event]
        require(len(ids) == 1, "Queue timer event needs one message ID")
        rows = [row for row in ledger["records"] if row["identity"] == f"{prefix}/{ids[0]}/{symbol}"]
        require(len(rows) == 1 and rows[0]["symbol"] == symbol
                and rows[0]["expected"]["outcome"] == "observed"
                and rows[0]["expected"]["state_sha256"] == sha(state),
                "Queue timer event lacks the matching message outcome")

    bind("queue-delayed-delivered", "clock-delay", "cellule::sdk::queue::Producer::send", b"1")
    if sdk:
        require(subjects["queue-lease-observed"] == subjects["queue-lease-recovered"],
                "Queue recovery changed the original lease message ID")
        bind("queue-lease-recovered", "clock-lease", "cellule::sdk::queue::Event::ack_all",
             b'{"attempts":2,"generation":2,"stale_refused":true}')


def verify_report(root, report_item, contract_bytes, cases, revision, source_inputs, test_sha256):
    inventory = load_contracts(contract_bytes, cases)
    require(inventory["status"] == "reviewed", "Primitive API inventory is incomplete")
    require(matches(revision, REVISION), "Invalid qualified source revision")
    inputs = {row["path"]: row["sha256"] for row in source_inputs}
    require(all(inputs.get(path) == digest for path, digest in inventory["sdk_roots"].items()),
            "Reviewed SDK roots differ from the verified source inputs")
    artifacts = Artifacts(root)
    report = artifacts.json(report_item)
    fields(report, "format status source_revision source_inputs_sha256 contracts binaries runs", "coverage report")
    require(format_one(report["format"]) and report["status"] == "acceptance"
            and report["source_revision"] == revision and report["source_inputs_sha256"] == source_digest(source_inputs)
            and report["contracts"] == {name: sha(data) for name, data in contract_bytes.items()},
            "Coverage report source, status or contract digests differ")

    binaries = {}
    for binary in array(report["binaries"], 128, "public executables"):
        fields(binary, "id role source_revision feature artifact", "executable manifest")
        require(matches(binary["id"], ID) and binary["id"] not in binaries
                and text(binary["role"]) and binary["role"] in ROLES
                and binary["source_revision"] == revision and binary["feature"] in FEATURES,
                "Duplicate, mixed-source or unsupported executable manifest")
        artifacts.path(binary["artifact"])
        binaries[binary["id"]] = binary

    expected = dict(cells(inventory))
    runs = array(report["runs"], len(expected), "primitive runs")
    covered = set()
    for run in runs:
        fields(run, "cell case configuration binaries command journal observations ledger", "primitive run")
        cell = run["cell"]
        require(text(cell) and cell in expected and cell not in covered, "Unknown/duplicate primitive coverage cell")
        covered.add(cell)
    require(covered == set(expected), f"Missing {len(set(expected) - covered)} mandatory primitive coverage cells")
    verified_guests = set()
    storage_verifiers = {NODE_STORAGE_ENTRY: verify_javascript_storage, PYTHON_STORAGE_ENTRY: verify_python_storage}
    for run in runs:
        entry, scenario, case, config, faults = expected[run["cell"]]
        require(run["case"] == case and same_config(run["configuration"], config),
                "Mislabeled primitive case/configuration")
        require(isinstance(run["binaries"], dict) and set(run["binaries"]) == ROLES, "Missing public executable role")
        selected = {}
        for role, ident in run["binaries"].items():
            require(matches(ident, ID) and ident in binaries and binaries[ident]["role"] == role
                    and binaries[ident]["feature"] == config["feature"], "Wrong executable role/feature mode")
            selected[role] = binaries[ident]
        require(config["feature"] != "native" or selected["test"]["artifact"]["sha256"] == test_sha256,
                "Native primitive test executable differs from task evidence")
        guest_sql = guest_sql_child_retry_profile(entry["id"], scenario, config)
        guest_named = guest_named_child_retry_profile(entry["id"], scenario, config)
        guest_queue = guest_queue_retry_profile(entry, scenario, config)
        verify_storage = storage_verifiers.get(entry["id"])
        if guest_sql or guest_named or guest_queue:
            verify_storage = verify_javascript_storage if config["feature"] == "javascript" else verify_python_storage
        if entry["id"] == "cell-queue" and scenario == "compatibility" and config["feature"] in CELL_QUEUE_APPS:
            package = selected["application"]["artifact"]
            require(config["backend"] in ("fleet", "bucket") and package["sha256"] != selected["voter"]["artifact"]["sha256"],
                    "Expected an ordinary CellQueue adapter and its separate handler")
            verify_cell_queue_app(artifacts.bytes(package), inputs, config["feature"])
        if verify_storage:
            application = selected["application"]
            require(application["artifact"]["sha256"] != selected["voter"]["artifact"]["sha256"],
                    "The guest application must be a separate voter package")
            if application["id"] not in verified_guests:
                verify_storage(artifacts.bytes(application["artifact"]), inputs)
                verified_guests.add(application["id"])
        command = run["command"]
        fields(command, "argv exit_code output", "primitive command")
        require(type(command["exit_code"]) is int and command["exit_code"] == 0 and command["argv"] == [
            selected["test"]["artifact"]["path"], case, "--exact", "--test-threads=1", "--nocapture"
        ], "Failed or non-exact primitive command")
        observations = artifacts.json(run["observations"])
        ledger = artifacts.json(run["ledger"])
        exact_test(artifacts.bytes(command["output"]).decode(), case, run_provenance(run, revision))
        check_observations(observations, config, selected, revision, case, faults,
                           guest_archive=guest_archive_retry_profile(entry["id"], scenario, config),
                           guest_sql_child=guest_sql, guest_named_child=guest_named, guest_queue=guest_queue)
        check_journal(read_journal(artifacts.bytes(run["journal"])), observations, cell_queue=entry["id"] == "cell-queue")
        check_ledger(ledger, entry, scenario, config, revision, case, artifacts)
        check_case_ledger(ledger, observations, scenario)
        check_sql_kv_reply_recovery(ledger, observations, entry, scenario, config)
        check_guest_named_child_retry(ledger, observations, entry, scenario, config)
        check_guest_queue_retry(ledger, observations, entry, scenario, config)
        check_held_sql_child(ledger, observations, entry, scenario, config)
        check_kv_operator_recovery(ledger, observations, entry, scenario, config)
        check_kv_retained_readback(ledger, observations, entry, scenario)
        check_kv_clock_recovery(ledger, observations, entry, scenario, config)
        check_queue_groups(observations, entry, scenario, config)
        check_queue_owner_loss(ledger, observations, entry, scenario, config)
        check_queue_clock(ledger, observations, entry, scenario, config)
        check_event_retry(ledger, observations, entry, scenario, config)
        check_stream_append_reply_loss(ledger, observations, entry, scenario, config)
        check_stream_successor(ledger, observations, entry, scenario, config)
    return {"entries": len(inventory["entries"]), "covered_cells": len(covered)}


RUN_CONTEXT = ("format platform cell entry scenario case source_revision configuration faults binaries processes "
               "artifact_prefix")

# The runner streams `docker events --format '{{json .}}'` for its execution.
# Each physical fault an observation records needs these Docker actions, after
# those of the fault before it. Each subject must match one alternative.
SIGKILL = {"9", "KILL", "SIGKILL"}
JOURNAL_RULES = {
    "leader-killed": ((("container", "kill", "signal", SIGKILL),
                       ("container", "die", "exitCode", {"137"})),),
    "quorum-refused": ((("container", "die", None, None),), (("network", "disconnect", None, None),)),
    "follower-caught-up": ((("container", "start", None, None),), (("network", "connect", None, None),)),
    "retained-restart": ((("container", "die", None, None), ("container", "start", None, None)),),
    "voter-replaced": ((("container", "start", None, None),),),
    "process-suspended": ((("container", "pause", None, None),),),
    "process-resumed": ((("container", "unpause", None, None),),),
    "old-writers-fenced": ((("container", "destroy", None, None),),),
    "joined-close": ((("container", "die", "exitCode", {"0"}),),),
    "successor-selected": ((("container", "die", "exitCode", {"0"}), ("container", "start", None, None)),),
}
# The execution's RustFS container carries this role label.
ROLE_LABEL = "io.cellule.primitive.role"
SLOT_ROLE_LABEL = "io.cellule.primitive.slot-role"
EXECUTION_LABEL = "io.cellule.primitive.run"
RUSTFS_RULES = {"rustfs-unavailable": "die", "rustfs-returned": "start"}


def read_journal(data):
    """Parse the runner's raw Docker event stream for one execution."""
    require(0 < len(data) <= MAX_JSON, "Invalid Docker event journal size")
    entries = []
    for line in data.decode().splitlines():
        if not line.strip():
            continue
        event = read_json(line.encode())
        actor = event.get("Actor") if isinstance(event, dict) else None
        require(isinstance(actor, dict) and isinstance(event.get("Type"), str) and isinstance(event.get("Action"), str)
                and isinstance(actor.get("Attributes") or {}, dict), "Invalid Docker event")
        attributes = actor.get("Attributes") or {}
        # Network events name the container in their attributes.
        subject = attributes.get("container") if event["Type"] == "network" else actor.get("ID")
        confirmation = event.get("timeNano")
        if (event["Type"], event["Action"]) == ("runner-clock", "offset"):
            require(type(confirmation) is int and confirmation > 0,
                    "Runner clock offset lacks a confirmation time")
        entries.append((event["Type"], event["Action"], subject, attributes, confirmation))
    require(entries, "Empty Docker event journal")
    return entries


def journal_match(entries, start, steps, subject=None, network=None):
    """Return the position after `steps` occur in order from `start`, or None."""
    position = start
    for kind, action, attribute, values in steps:
        position = next((index + 1 for index in range(position, len(entries))
                         if entries[index][:2] == (kind, action)
                         and (entries[index][2] == subject if subject is not None
                              else entries[index][3].get(ROLE_LABEL) == "rustfs")
                         and (kind != "network" or (network is not None and entries[index][3].get("name") == network))
                         and (attribute is None or entries[index][3].get(attribute) in values)), None)
        if position is None:
            return None
    return position


def replacement_standby(subjects, source_voters):
    subjects = set(subjects)
    standby = subjects - source_voters
    require(len(subjects) == 2 and len(standby) == 1,
            "Replacement must name one initial voter and one standby")
    return next(iter(standby))


def retained_start_after_kill(entries, killed_at, cursor, subject):
    """Match the first start of the same container after its verified death."""
    for index in range(killed_at, len(entries)):
        kind, action, actor, _, _ = entries[index]
        if kind != "container" or actor != subject:
            continue
        if action in {"create", "destroy"}:
            return None
        if action == "start":
            return index + 1 if index >= cursor else None
    return None


def check_journal(entries, observation, *, cell_queue=False):
    """Refuse physical faults the Docker daemon did not record, or recorded out of order."""
    voters = {process["id"] for process in observation["processes"]}
    executions = {attrs[EXECUTION_LABEL] for kind, action, subject, attrs, _ in entries
                  if (kind, action) == ("container", "create") and subject in voters
                  and attrs.get(ROLE_LABEL) == "voter" and matches(attrs.get(EXECUTION_LABEL), ID)}
    require(len(executions) <= 1, "Docker journal mixes voter executions")
    network = next((f"cprim-{execution}" for execution in executions), None)
    cursor = clock_cursor = 0
    clock_entries = {}
    leader_deaths = {}
    for event in observation["events"]:
        kind = event["kind"]
        if kind in CLOCK_DIRECTIONS:
            subject, = event["subjects"]
            before = str(event["clock"]["offset_before_ms"])
            after = str(event["clock"]["offset_after_ms"])
            end = next((index + 1 for index in range(clock_cursor, len(entries))
                        if entries[index][:3] == ("runner-clock", "offset", subject)
                        and entries[index][3].get("before") == before
                        and entries[index][3].get("after") == after), None)
            require(end is not None, f"Runner journal lacks {kind} offset readback for the selected voter")
            clock_cursor = end
            clock_entries[event["sequence"]] = end - 1
            continue
        if kind in RUSTFS_RULES:
            end = journal_match(entries, cursor, (("container", RUSTFS_RULES[kind], None, None),))
            require(end is not None, f"Docker journal lacks {kind} after the preceding fault")
            cursor = end
            continue
        if kind == "voter-replaced":
            source_voters = {voter for group in observation["groups"] for voter in group["voters"]}
            standby = replacement_standby(event["subjects"], source_voters)
            require(standby in voters, "Replacement names an unobserved standby")
            end = journal_match(entries, cursor, (("container", "start", SLOT_ROLE_LABEL, {"standby"}),), standby)
            require(end is not None, "Docker journal lacks voter-replaced standby start after the preceding fault")
            cursor = end
            continue
        if cell_queue and kind in ("undeployed", "redeployed"):
            require(len(event["subjects"]) == len(voters) == 3 and set(event["subjects"]) == voters,
                    f"{kind} must cover all original voters")
            step = ("die", "exitCode", {"0"}) if kind == "undeployed" else ("start", None, None)
            ends = [journal_match(entries, cursor, (("container", *step),), subject) for subject in voters]
            require(all(ends), f"Docker journal lacks {kind} for all voters after the preceding fault")
            cursor = max(ends)
            continue
        if kind not in JOURNAL_RULES:
            continue
        alternatives = JOURNAL_RULES[kind]
        ends = []
        subjects = event["subjects"]
        for subject in (subject for subject in subjects if subject in voters):
            matched = [end for steps in alternatives
                       if (end := journal_match(entries, cursor, steps, subject, network)) is not None]
            if kind == "retained-restart" and subject in leader_deaths:
                # A previous leader-killed observation already proved this
                # container's exit. Only its later start is new evidence.
                killed_at = leader_deaths.pop(subject)
                end = retained_start_after_kill(entries, killed_at, cursor, subject)
                if end is not None:
                    matched.append(end)
            require(matched,
                    f"Docker journal lacks {kind} for voter {subject[:12]} after the preceding fault")
            end = min(matched)
            if kind == "leader-killed":
                leader_deaths[subject] = end
            ends.append(end)
        require(ends, f"Docker journal lacks {kind} for any observed voter")
        cursor = max(ends)

    events = observation["events"]
    if any(event["kind"] in KV_TTL_READBACKS for event in events):
        recorded = {index for index, entry in enumerate(entries) if entry[:2] == ("runner-clock", "offset")}
        require(recorded == set(clock_entries.values()), "KV TTL journal contains an unobserved clock offset")
        previous = 0
        for _, cuts, _ in kv_ttl_clock_windows(events, kv_ttl_phase_events(events)):
            confirmations = {entries[clock_entries[event["sequence"]]][4] for event in cuts}
            require(len(confirmations) == 1 and min(confirmations) > previous,
                    "KV TTL clock cut needs one coordinated confirmation after its preceding cut")
            previous = next(iter(confirmations))


def check_run(root, context_path, output_path, repository=ROOT, journal_path=None, development=False):
    """Verify one run's artifacts before a runner cites them in a report.

    This repeats the report's per-run observation, ledger and provenance checks
    against the contracts at this source. It admits nothing: acceptance still
    needs a reviewed inventory, every cell, the exact command and its log. A
    Docker run also needs its execution's Docker event journal. A development
    run is checked only with `development`, and never becomes evidence.
    """
    package = repository / PACKAGE
    contracts = {name: (package / name).read_bytes() for name in CONTRACTS}
    tasks = read_json((package / "tasks.json").read_bytes())["tasks"]
    task = next(task for task in tasks if task["id"] == "CG-17")
    expected = dict(cells(load_contracts(contracts, {case["name"] for case in task["test_cases"]})))
    context = read_json(Path(context_path).read_bytes())
    fields(context, RUN_CONTEXT, "primitive run context")
    require(context["platform"] in PLATFORMS, "Unknown primitive run platform")
    require(context["platform"] == "docker" or development,
            "A development run is not primitive evidence; check its shape with --development")
    require((journal_path is not None) == (context["platform"] == "docker"),
            "A Docker run needs its Docker event journal, and only a Docker run has one")
    require(format_one(context["format"]) and context["cell"] in expected, "Unknown primitive coverage cell")
    entry, scenario, case, config, faults = expected[context["cell"]]
    require(context["entry"] == entry["id"] and context["scenario"] == scenario and context["case"] == case
            and same_config(context["configuration"], config) and isinstance(context["faults"], list)
            and sorted(context["faults"]) == sorted(faults), "Run context mislabels its primitive coverage cell")
    if scenario in SCOPED_SCENARIOS:
        require(tuple(context["faults"]) == SCOPED_SCENARIOS[scenario][1], "Misordered cross-family run context")
    revision = context["source_revision"]
    require(matches(revision, REVISION), "Invalid qualified source revision")
    require(isinstance(context["binaries"], dict) and set(context["binaries"]) == ROLES
            and all(matches(digest, SHA) for digest in context["binaries"].values()),
            "Run context must hash every executable role")
    root = Path(root).resolve()
    directory = inside(root, context["artifact_prefix"])
    observed = (directory / "observations.json").read_bytes()
    recorded = (directory / "ledger.json").read_bytes()
    observations, ledger = read_json(observed), read_json(recorded)
    binaries = {role: {"artifact": {"sha256": digest}} for role, digest in context["binaries"].items()}
    check_observations(observations, config, binaries, revision, case, faults, development,
                       guest_archive=guest_archive_retry_profile(entry["id"], scenario, config),
                       guest_sql_child=guest_sql_child_retry_profile(entry["id"], scenario, config),
                       guest_named_child=guest_named_child_retry_profile(entry["id"], scenario, config),
                       guest_queue=guest_queue_retry_profile(entry, scenario, config))
    require(observations["platform"] == context["platform"], "Observations name another platform than the runner's")
    require(observations["processes"] == context["processes"], "Observations differ from the runner's processes")
    if journal_path is not None:
        check_journal(read_journal(Path(journal_path).read_bytes()), observations, cell_queue=entry["id"] == "cell-queue")
    check_ledger(ledger, entry, scenario, config, revision, case, Artifacts(root))
    check_case_ledger(ledger, observations, scenario)
    check_sql_kv_reply_recovery(ledger, observations, entry, scenario, config)
    check_guest_named_child_retry(ledger, observations, entry, scenario, config)
    check_guest_queue_retry(ledger, observations, entry, scenario, config)
    check_held_sql_child(ledger, observations, entry, scenario, config)
    check_kv_operator_recovery(ledger, observations, entry, scenario, config)
    check_kv_retained_readback(ledger, observations, entry, scenario)
    check_kv_clock_recovery(ledger, observations, entry, scenario, config)
    check_queue_groups(observations, entry, scenario, config)
    check_queue_owner_loss(ledger, observations, entry, scenario, config)
    check_queue_clock(ledger, observations, entry, scenario, config)
    check_event_retry(ledger, observations, entry, scenario, config)
    check_stream_append_reply_loss(ledger, observations, entry, scenario, config)
    check_stream_successor(ledger, observations, entry, scenario, config)
    markers, _ = evidence_markers(Path(output_path).read_text())
    require(markers.get(context["cell"]) == {
        "cell": context["cell"], "source_revision": revision, "configuration": config,
        "observations_sha256": sha(observed), "ledger_sha256": sha(recorded),
    }, "Test output lacks matching configuration and artifact provenance")
    return {"cell": context["cell"], "platform": context["platform"], "records": len(ledger["records"]),
            "groups": len(observations["groups"]), "events": len(observations["events"])}


def check_catalog(root):
    package = root / PACKAGE
    contracts = {name: (package / name).read_bytes() for name in CONTRACTS}
    tasks = read_json((package / "tasks.json").read_bytes())["tasks"]
    task = next(task for task in tasks if task["id"] == "CG-17")
    cases = {case["name"] for case in task["test_cases"]}
    inventory = load_contracts(contracts, cases)
    for path, digest in inventory["sdk_roots"].items():
        require(sha((root / path).read_bytes()) == digest, f"SDK root changed; update primitive inventory: {path}")
    for entry in inventory["entries"]:
        for owner in entry["owners"]:
            require(inside(root.resolve(), owner).is_file(), f"Missing primitive owner: {owner}")
    required_cells = list(cells(inventory))
    language_cells = dict.fromkeys(LANGUAGE_ROOTS, 0)
    for _, (entry, _, _, _, _) in required_cells:
        if "language" in entry:
            language_cells[entry["language"]] += 1
    return {"inventory_status": inventory["status"], "entries": len(inventory["entries"]),
            "public_symbols": sum(len(entry["symbols"]) for entry in inventory["entries"]),
            "unclassified_exports": len(inventory["unclassified"]),
            "required_cells_for_listed_entries": len(required_cells), "language_raft_cells": language_cells,
            "cases_without_cells": cases_without_cells(inventory, cases)}


def item_kind(item):
    inner = item.get("inner") if isinstance(item, dict) else None
    if isinstance(inner, str):
        return inner
    require(isinstance(inner, dict) and len(inner) == 1, "Invalid rustdoc item")
    return next(iter(inner))


def doc_hidden(item):
    return any(isinstance(attr, dict) and isinstance(attr.get("other"), str) and HIDDEN.match(attr["other"])
               for attr in item["attrs"])


def read_rustdoc(data, crate):
    def constant(value):
        raise CoverageError(f"Non-finite JSON number: {value}")

    require(0 < len(data) <= MAX_RUSTDOC, f"Invalid rustdoc JSON size: {crate}")
    doc = json.loads(data, parse_constant=constant)
    require(isinstance(doc, dict) and type(doc.get("format_version")) is int, f"Invalid rustdoc JSON: {crate}")
    require(doc["format_version"] == RUSTDOC_FORMAT,
            f"Unreviewed rustdoc JSON format {doc['format_version']} for {crate}; review the export walker")
    require(doc.get("includes_private") is False, f"Rustdoc JSON includes private items: {crate}")
    require(all(isinstance(doc.get(key), dict) for key in ("index", "paths", "external_crates", "target"))
            and text(doc["target"].get("triple")), f"Invalid rustdoc JSON tables: {crate}")
    root = doc["index"].get(str(doc.get("root")))
    require(isinstance(root, dict) and root.get("name") == crate and item_kind(root) == "module"
            and root["inner"]["module"].get("is_crate") is True, f"Rustdoc JSON does not document crate {crate}")
    return doc


class ExportGraph:
    """Public names of one feature mode, resolved across the audited crates.

    Every public binding is a symbol, including renamed re-exports and glob
    imports. A module is expanded once, under its canonical path, so a module
    alias adds only its own name; members are listed once per type, under the
    type's canonical path. Canonical paths prefer visible names, the earlier
    audited root, original names, fewer segments, then lexical order. Inherent
    associated items and trait items are required; fields and variants are
    optional.
    """

    def __init__(self, docs):
        self.docs = docs
        self.own = {crate: {(tuple(summary["path"]), summary["kind"]): ident
                            for ident, summary in doc["paths"].items() if summary["crate_id"] == 0}
                    for crate, doc in docs.items()}
        self.names = {}

    def item(self, ref):
        return self.docs[ref[1]]["index"][ref[2]]

    def kind(self, ref):
        return ref[3] if ref[0] == "leaf" else item_kind(self.item(ref))

    def resolve(self, crate, ident):
        """Return a documented ("item", crate, id) or an external ("leaf", crate, path, kind)."""
        doc, ident = self.docs[crate], str(ident)
        if ident in doc["index"]:
            return "item", crate, ident
        summary = doc["paths"].get(ident)
        require(isinstance(summary, dict), f"Unresolved rustdoc reference in {crate}: {ident}")
        path = "::".join(summary["path"])
        require(summary["crate_id"] != 0, f"Public name resolves to an undocumented item: {path}")
        other = doc["external_crates"][str(summary["crate_id"])]["name"]
        if other in self.docs:
            target = self.own[other].get((tuple(summary["path"]), summary["kind"]))
            require(target in self.docs[other]["index"], f"Unresolved {other} re-export: {path}")
            return "item", other, target
        require(other != "cellule" and not other.startswith("cellule_"),
                f"Re-exported Cellule crate lacks rustdoc JSON: {other}")
        return "leaf", other, path, summary["kind"]

    def namespace(self, ref):
        kind = self.kind(ref)
        space = NAMESPACES.get(kind, "macro" if kind in ("proc_attribute", "proc_derive") else None)
        require(space is not None, f"Unsupported public item kind: {kind}")
        return space

    def bindings(self, module):
        """Public names of one module; explicit names shadow glob imports."""
        cached = self.names.get(module)
        require(cached is not False, "Cyclic glob re-export")
        if cached is not None:
            return cached
        self.names[module] = False
        crate, index = module[1], self.docs[module[1]]["index"]
        explicit, globs = {}, []
        for child_id in self.item(module)["inner"]["module"]["items"]:
            child = index.get(str(child_id))
            require(isinstance(child, dict), f"Missing rustdoc module item in {crate}: {child_id}")
            kind = item_kind(child)
            if child["visibility"] != "public" or kind == "impl":
                continue
            if kind == "use":
                use = child["inner"]["use"]
                if use["is_glob"]:
                    globs.append((use, doc_hidden(child)))
                    continue
                name = use["name"]
                target = (("leaf", "", use["source"], "primitive") if use["id"] is None
                          else self.resolve(crate, use["id"]))
            elif kind == "extern_crate":
                name, extern = child["name"], child["inner"]["extern_crate"]["name"]
                target = "leaf", extern, extern, "extern_crate"
            else:
                name, target = child["name"], ("item", crate, str(child_id))
            hidden = doc_hidden(child) or (target[0] == "item" and doc_hidden(self.item(target)))
            explicit.setdefault((name, self.namespace(target)), []).append((target, hidden))
        names = {key: list(values) for key, values in explicit.items()}
        for use, glob_hidden in globs:
            require(use["id"] is not None, f"Invalid glob re-export: {use['source']}")
            source = self.resolve(crate, use["id"])
            require(source[0] == "item", f"Glob re-export from a crate without rustdoc JSON: {use['source']}")
            if self.kind(source) == "module":
                imported = self.bindings(source)
            else:
                require(self.kind(source) == "enum", f"Unsupported glob re-export: {use['source']}")
                variants = (("item", source[1], str(variant)) for variant in
                            self.item(source)["inner"]["enum"]["variants"])
                imported = {(self.item(ref)["name"], "value"): [(ref, doc_hidden(self.item(ref)))] for ref in variants}
            for key, values in imported.items():
                if key not in explicit:
                    current = names.setdefault(key, [])
                    current.extend([(ref, hidden or glob_hidden) for ref, hidden in values
                                    if (ref, hidden or glob_hidden) not in current])
        self.names[module] = names
        return names

    def aliased(self, alias):
        aliased = self.item(alias)["inner"]["type_alias"]["type"]
        if not (isinstance(aliased, dict) and isinstance(aliased.get("resolved_path"), dict)):
            return None
        owner = self.resolve(alias[1], aliased["resolved_path"]["id"])
        return owner if owner[0] == "item" and self.kind(owner) in TYPE_KINDS else None

    def members(self, owner):
        item, index = self.item(owner), self.docs[owner[1]]["index"]
        kind = item_kind(item)
        inner = item["inner"][kind]

        def member(ident):
            value = index.get(str(ident))
            require(isinstance(value, dict), f"Missing rustdoc member of {item['name']}: {ident}")
            return value

        if kind == "trait":
            return [(value["name"], item_kind(value), True, doc_hidden(value)) for value in map(member, inner["items"])]
        result = []
        for block in map(member, inner["impls"]):
            impl = block["inner"]["impl"]
            # Trait, blanket and auto-trait impls implement contracts listed
            # with their traits; only inherent items add operations here.
            if impl["trait"] is not None or impl["blanket_impl"] is not None or impl["is_synthetic"]:
                continue
            result.extend((value["name"], item_kind(value), True, doc_hidden(value) or doc_hidden(block))
                          for value in map(member, impl["items"]) if value["visibility"] == "public")
        fields = []
        if kind == "enum":
            result.extend((value["name"], "variant", False, doc_hidden(value))
                          for value in map(member, inner["variants"]))
        elif kind == "union":
            fields = inner["fields"]
        elif isinstance(inner["kind"], dict) and "plain" in inner["kind"]:
            fields = inner["kind"]["plain"]["fields"]
        result.extend((value["name"], "struct_field", False, doc_hidden(value))
                      for value in map(member, fields) if value["visibility"] == "public")
        return result

    def modules(self):
        """Canonical module paths: visible, then the earliest root, original names, shortest, lexical."""
        roots, children, seen = {}, {}, set()
        for rank, (prefix, crate, segments) in enumerate(EXPORT_ROOTS):
            module = ("item", crate, str(self.docs[crate]["root"]))
            for segment in segments:
                found = self.bindings(module).get((segment, "type"), [])
                require(len(found) == 1 and self.kind(found[0][0]) == "module", f"Missing audited module: {prefix}")
                module = found[0][0]
            roots[module] = rank, prefix
        pending = list(roots)
        seen.update(pending)
        while pending:
            module = pending.pop()
            for (name, _), targets in self.bindings(module).items():
                for target, hidden in targets:
                    if target[0] == "item" and self.kind(target) == "module":
                        children.setdefault(module, []).append((target, name, hidden))
                        if target not in seen:
                            seen.add(target)
                            pending.append(target)
        # Keys only grow along a path, so the first key popped for a module is its best.
        canonical, queue = {}, [((False, rank, False, prefix.count("::"), prefix), module)
                                for module, (rank, prefix) in roots.items()]
        heapq.heapify(queue)
        while queue:
            key, module = heapq.heappop(queue)
            if module in canonical:
                continue
            canonical[module] = key
            hidden, rank, renamed, depth, prefix = key
            for child, name, child_hidden in children.get(module, ()):
                if child not in canonical:
                    heapq.heappush(queue, ((hidden or child_hidden, rank, renamed or name != self.item(child)["name"],
                                            depth + 1, f"{prefix}::{name}"), child))
        return canonical

    def exports(self):
        """Return {qualified symbol: facts} for every audited root."""
        symbols, owners = {}, {}

        def record(path, kind, required, hidden, enum=None):
            facts = symbols.setdefault(path, {"kinds": set(), "required": False, "hidden": True, "enum": None})
            facts["kinds"].add(kind)
            facts["required"] |= required
            facts["hidden"] &= hidden
            facts["enum"] = facts["enum"] or enum

        for module, (module_hidden, rank, module_renamed, depth, prefix) in self.modules().items():
            for (name, _), targets in self.bindings(module).items():
                path = f"{prefix}::{name}"
                for target, hidden in targets:
                    hidden |= module_hidden
                    kind = self.kind(target)
                    record(path, kind, True, hidden)
                    owner = (None if target[0] != "item" else target if kind in TYPE_KINDS
                             else self.aliased(target) if kind == "type_alias" else None)
                    if owner is not None:
                        renamed = module_renamed or owner != target or name != self.item(target)["name"]
                        owners.setdefault(owner, []).append((hidden, rank, renamed, depth + 1, path))
        for owner, sites in owners.items():
            hidden, _, _, _, path = min(sites)
            for name, kind, required, member_hidden in self.members(owner):
                record(f"{path}::{name}", kind, required, hidden or member_hidden,
                       path if kind == "variant" else None)
        return symbols


def audit_symbols(inventory, exports):
    """Diff a classified inventory against one compiled export set.

    Naming one variant of an enum makes every variant of that enum required.
    """
    classified = {symbol for entry in inventory["entries"] if "language" not in entry for symbol in entry["symbols"]}
    pending = set(inventory["unclassified"])
    touched = {exports[symbol]["enum"] for symbol in classified if symbol in exports and exports[symbol]["enum"]}
    required = {symbol for symbol, facts in exports.items() if facts["required"] or facts["enum"] in touched}
    unclassified = required - classified
    problems = [f"{message} ({len(symbols)}):\n  " + "\n  ".join(sorted(symbols)) for message, symbols in (
        ("Inventory names symbols absent from the compiled exports", classified - set(exports)),
        ("Unclassified compiled exports", unclassified - pending),
        ("Unclassified list names classified, optional or absent exports", pending - unclassified)) if symbols]
    require(not problems, "\n".join(problems))
    return {"compiled_symbols": len(exports), "required_symbols": len(required),
            "classified_required_symbols": len(required & classified), "unclassified_exports": len(unclassified)}


def audit_exports(inventory, load):
    """Audit every feature mode. `load(mode)` returns {crate: rustdoc JSON}."""
    exports, modes = {}, {}
    for mode in EXPORT_MODES:
        docs = load(mode)
        require(isinstance(docs, dict) and set(docs) == set(EXPORT_CRATES), f"Incomplete {mode} rustdoc crates")
        targets = {doc["target"]["triple"] for doc in docs.values()}
        require(len(targets) == 1, f"Mixed rustdoc targets in {mode}")
        exports[mode] = ExportGraph(docs).exports()
        modes[mode] = {"target": targets.pop(), "compiled_symbols": len(exports[mode])}
        del docs  # One mode's JSON is held at a time.
    # Require the exact reviewed delta, including optional fields and variants.
    # A namespace wildcard would silently accept new public APIs.
    optional = {name for entry in inventory["entries"] if entry["id"] == "unkernel" for name in entry["symbols"]}
    reference = exports["native"]
    require(not optional.intersection(reference), "Mixed-only exports present in native")
    for mode, symbols in exports.items():
        expected = reference.keys() | (optional if mode == "mixed" else set())
        changed = expected ^ symbols.keys()
        changed.update(name for name in reference.keys() & symbols.keys() if symbols[name] != reference[name])
        require(not changed, f"Compiled exports differ in {mode} ({len(changed)}):\n  " + "\n  ".join(sorted(changed)))
    return {"modes": modes, **audit_symbols(inventory, exports["mixed"])}


def rustdoc_command(flags):
    packages = [argument for package in EXPORT_CRATES.values() for argument in ("-p", package)]
    return ["cargo", "doc", "--no-deps", "--lib", "--locked", *flags, *packages]


def generate_rustdoc(root, output):
    """Write output/<mode>/<crate>.json with the checkout's pinned toolchain."""
    output.mkdir(parents=True)
    sysroot = subprocess.run(["rustc", "--print", "sysroot"], cwd=root, check=True,
                             capture_output=True, text=True).stdout.strip()
    rustdoc = Path(sysroot) / "bin" / "rustdoc"
    require(rustdoc.is_file(), f"Missing rustdoc in toolchain {sysroot}")
    metadata = json.loads(subprocess.run(["cargo", "metadata", "--format-version", "1", "--no-deps", "--locked"],
                                         cwd=root, check=True, capture_output=True).stdout)
    documents = Path(metadata["target_directory"]) / "doc"
    with tempfile.TemporaryDirectory(prefix="cellule-rustdoc-") as scratch:
        # Only rustdoc may accept unstable options. Exposing RUSTC_BOOTSTRAP to
        # rustc or build scripts changes their probes and rebuilds dependencies.
        wrapper = Path(scratch) / "rustdoc"
        wrapper.write_text(f'#!/bin/sh\nRUSTC_BOOTSTRAP=1 exec {shlex.quote(str(rustdoc))} "$@"\n')
        wrapper.chmod(0o755)
        environment = {key: value for key, value in os.environ.items()
                       if key not in ("CARGO_ENCODED_RUSTDOCFLAGS", "RUSTC_BOOTSTRAP")}
        environment.update(RUSTDOC=str(wrapper), RUSTDOCFLAGS=" ".join(RUSTDOC_FLAGS))
        for mode, flags in EXPORT_MODES.items():
            for crate in EXPORT_CRATES:
                (documents / f"{crate}.json").unlink(missing_ok=True)
            subprocess.run(rustdoc_command(flags), cwd=root, env=environment, check=True)
            (output / mode).mkdir()
            for crate in EXPORT_CRATES:
                shutil.copyfile(documents / f"{crate}.json", output / mode / f"{crate}.json")


def rustdoc_loader(directory):
    def load(mode):
        return {crate: read_rustdoc((directory / mode / f"{crate}.json").read_bytes(), crate)
                for crate in EXPORT_CRATES}
    return load


def audit_catalog(root, rustdoc=None, save=None):
    catalog = check_catalog(root)
    inventory = read_json((root / PACKAGE / "primitive-inventory.json").read_bytes())
    if rustdoc is not None:
        require(save is None, "Pass either --rustdoc or --save-rustdoc")
        return {**catalog, **audit_exports(inventory, rustdoc_loader(rustdoc))}
    with tempfile.TemporaryDirectory(prefix="cellule-sdk-exports-") as scratch:
        directory = save or Path(scratch) / "rustdoc"
        generate_rustdoc(root, directory)
        return {**catalog, **audit_exports(inventory, rustdoc_loader(directory))}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["check-catalog", "audit-exports", "check-run"])
    parser.add_argument("--rustdoc", type=Path,
                        help="audit-exports: reuse JSON from --save-rustdoc for the same source")
    parser.add_argument("--save-rustdoc", type=Path, help="audit-exports: keep generated JSON in this new directory")
    parser.add_argument("--root", type=Path, help="check-run: the report root holding the run's artifacts")
    parser.add_argument("--context", type=Path, help="check-run: the runner's format-1 run context")
    parser.add_argument("--output", type=Path, help="check-run: the test's captured output")
    parser.add_argument("--journal", type=Path, help="check-run: the execution's Docker event journal")
    parser.add_argument("--development", action="store_true",
                        help="check-run: check a development run's shape; it is never evidence")
    args = parser.parse_args()
    try:
        run_options = (args.root, args.context, args.output)
        if args.command == "check-run":
            require(all(option is not None for option in run_options)
                    and args.rustdoc is None and args.save_rustdoc is None,
                    "check-run takes --root, --context, --output and, for a Docker run, --journal")
            result = check_run(*run_options, journal_path=args.journal, development=args.development)
        elif args.command == "check-catalog":
            require(args.rustdoc is None and args.save_rustdoc is None and args.journal is None
                    and not args.development and all(option is None for option in run_options),
                    "check-catalog takes no options")
            result = check_catalog(ROOT)
        else:
            require(all(option is None for option in run_options) and args.journal is None and not args.development,
                    "audit-exports takes only rustdoc options")
            result = audit_catalog(ROOT, args.rustdoc, args.save_rustdoc)
        print(json.dumps(result, indent=2))
    except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError) as error:
        print(f"primitive coverage: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
