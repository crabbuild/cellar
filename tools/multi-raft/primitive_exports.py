#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""The compiled `cellar::sdk` export surface, read from rustdoc JSON.

The walk starts at `cellar::sdk` and follows public re-exports, renames and
glob imports; explicit names shadow glob imports, as the compiler resolves
them. It records modules and items, enum variants, public fields (as
`Type.field`), inherent associated items and trait items, including
`#[doc(hidden)]` items: they compile into the public API.

Types and traits that another workspace crate defines are walked with their
members when that crate's document is supplied. A whole module re-exported
from another crate, and any third-party item, is an opaque leaf: its own
crate owns that surface. Every path names an item, and aliases of one item
share its identity.
"""

import argparse
import collections
import json
from pathlib import Path
import sys

import primitive_coverage as coverage

ROOT = ("cellar", "sdk")
# rustdoc JSON documents the surface needs: the SDK crate and the workspace
# crates whose types it re-exports.
DOCUMENTS = ("cellar", "cellar_native", "cellar_logic", "cellar_ltx")
TYPES = {"struct", "enum", "union"}
WALKED = TYPES | {"trait"}
# Kinds bound to their owning type or trait.
MEMBERS = {"field", "variant", "method", "assoc_const", "assoc_type",
           "trait_function", "trait_assoc_const", "trait_assoc_type"}


class SurfaceError(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise SurfaceError(message)


def inner(item):
    require(isinstance(item.get("inner"), dict) and len(item["inner"]) == 1, "Unknown rustdoc item shape")
    (kind, body), = item["inner"].items()
    return kind, body


class Crate:
    def __init__(self, doc):
        require(isinstance(doc, dict) and {"root", "index", "paths", "format_version"} <= set(doc),
                "Not a rustdoc JSON crate document")
        self.doc = doc
        self.index = doc["index"]
        self.summaries = doc["paths"]
        root = self.item(doc["root"])
        require(root is not None and isinstance(root.get("name"), str), "Missing rustdoc crate root")
        self.name = root["name"]
        self.local = {tuple(summary["path"]): ident for ident, summary in self.summaries.items()
                      if summary.get("crate_id") == 0}

    def item(self, ident):
        return None if ident is None else self.index.get(str(ident))


class Walk:
    def __init__(self, docs):
        crates = [Crate(doc) for doc in docs]
        self.crates = {crate.name: crate for crate in crates}
        require(len(self.crates) == len(crates), "Duplicate rustdoc crate document")
        require(ROOT[0] in self.crates, "Missing the cellar crate document")
        self.paths = {}

    def record(self, path, kind, identity):
        name = "::".join(path)
        previous = self.paths.get(name)
        require(previous is None or previous == (kind, identity), f"Ambiguous export path: {name}")
        self.paths[name] = (kind, identity)

    def resolve(self, crate, ident, glob=False):
        """The defining crate and item, or None for an opaque external leaf."""
        if crate.item(ident) is not None:
            return crate, str(ident)
        summary = crate.summaries.get(str(ident)) if ident is not None else None
        require(summary is not None, f"Unresolved re-export in {crate.name}")
        owner = self.crates.get(summary["path"][0])
        if owner is None or (summary["kind"] not in WALKED and not glob):
            return None
        target = owner.local.get(tuple(summary["path"]))
        require(target is not None and owner.item(target) is not None,
                f"Missing {'::'.join(summary['path'])} in its crate document")
        return owner, target

    def names(self, crate, ident, active):
        """Public names of a module: explicit names shadow glob imports."""
        _, body = inner(crate.item(ident))
        explicit, globs = collections.defaultdict(list), []
        for child in body["items"]:
            item = crate.item(child)
            if item is None or item.get("visibility") != "public":
                continue
            kind, value = inner(item)
            if kind == "use":
                if value["is_glob"]:
                    globs.append(value)
                else:
                    explicit[value["name"]].append((crate, "use", value))
            elif kind != "impl" and item.get("name") is not None:
                explicit[item["name"]].append((crate, "item", str(child)))
        names = dict(explicit)
        for value in globs:
            resolved = self.resolve(crate, value["id"], glob=True)
            require(resolved is not None, f"Unresolved glob re-export: {value['source']}")
            owner, target = resolved
            require(inner(owner.item(target))[0] == "module", f"Glob re-export of a non-module: {value['source']}")
            require((owner.name, target) not in active, f"Cyclic glob re-export: {value['source']}")
            for name, values in self.names(owner, target, active | {(owner.name, target)}).items():
                names.setdefault(name, values)
        return names

    def module(self, crate, ident, prefix, active):
        for name, values in sorted(self.names(crate, ident, active).items()):
            path = prefix + (name,)
            for owner, how, value in values:
                if how == "item":
                    self.visit(owner, value, path, active)
                    continue
                resolved = self.resolve(owner, value["id"])
                if resolved is not None:
                    self.visit(*resolved, path, active)
                else:
                    summary = owner.summaries[str(value["id"])]
                    self.record(path, "external_" + summary["kind"], "::".join(summary["path"]))

    def visit(self, crate, ident, path, active):
        item = crate.item(ident)
        kind, body = inner(item)
        self.record(path, kind, f"{crate.name}:{ident}")
        if kind == "module":
            require((crate.name, ident) not in active, f"Cyclic module re-export: {'::'.join(path)}")
            self.module(crate, ident, path, active | {(crate.name, ident)})
        elif kind in TYPES:
            for impl in body["impls"]:
                self.inherent(crate, impl, path)
            if kind == "enum":
                for variant in body["variants"]:
                    self.record(path + (crate.item(variant)["name"],), "variant", f"{crate.name}:{variant}")
            fields = []
            if kind == "union":
                fields = body["fields"]
            elif kind == "struct" and isinstance(body["kind"], dict):
                shape = body["kind"]
                fields = shape["plain"]["fields"] if "plain" in shape else [
                    field for field in shape.get("tuple", []) if field is not None]
            for field in fields:
                child = crate.item(field)
                if child is not None and child.get("visibility") == "public":
                    # Fields use access syntax: they share no namespace with methods.
                    self.record(path[:-1] + (f"{path[-1]}.{child['name']}",), "field", f"{crate.name}:{field}")
        elif kind == "trait":
            for member in body["items"]:
                child = crate.item(member)
                self.record(path + (child["name"],), "trait_" + inner(child)[0], f"{crate.name}:{member}")

    def inherent(self, crate, ident, path):
        item = crate.item(ident)
        if item is None:
            return
        _, body = inner(item)
        if body["trait"] is not None or body.get("is_synthetic") or body.get("blanket_impl") is not None:
            return
        for member in body["items"]:
            child = crate.item(member)
            if child is not None and child.get("visibility") == "public":
                kind = inner(child)[0]
                self.record(path + (child["name"],), "method" if kind == "function" else kind,
                            f"{crate.name}:{member}")


def surface(docs):
    """Map each exported `cellar::sdk` path to `(kind, item identity)`."""
    walk = Walk(docs)
    cellar = walk.crates[ROOT[0]]
    _, body = inner(cellar.item(cellar.doc["root"]))
    sdk = [str(child) for child in body["items"] if (cellar.item(child) or {}).get("name") == ROOT[1]]
    require(len(sdk) == 1 and inner(cellar.item(sdk[0]))[0] == "module", "Missing cellar::sdk module")
    walk.visit(cellar, sdk[0], ROOT, frozenset())
    return walk.paths


def owner(path):
    """The owning type or trait path of a member path."""
    head, _, tail = path.rpartition("::")
    return head if "." not in tail else f"{head}::{tail.split('.', 1)[0]}"


# The classes, defined in primitive_coverage.EXPORT_CLASSES, for exports that
# are not inventoried operations. Only `verification` names a subtree, and it
# classifies only items with no path outside that subtree.
CLASSES = {
    "codec": "stateless encoding, decoding, validation and digest functions",
    "configuration": "limits, options and policies that a host or primitive reads",
    "definition": "contracts an application implements or composes to declare cells and services",
    "host": "embedding, node and runtime lifecycle, storage and replication hosts",
    "namespace": "a public module",
    "observability": "metrics, usage, status, diagnostics and observations",
    "operator": "fleet management and operator control",
    "value": "passive data: values, identifiers, errors, requests, responses and outcomes",
    "verification": "the unstable integration surface under consensus::verification",
}
SUBTREE = {"verification"}
CALLABLE = {"method", "trait_function"}


def classify(paths, entries, classes):
    """Classify each exported item, returning `(classes, problems)`.

    An item is an operation when any of its paths is an inventoried symbol.
    Otherwise it takes the class listed for one of its paths, then a listed
    subtree that contains every one of its paths, then its owner's class for a
    data member. A callable member
    inherits only from an owner that is not a handle: a handle is an
    inventoried type or trait, or one with any inventoried member, and each
    of its callable members must be inventoried or listed. A handle cannot
    hide an operation behind its owner's class.
    """
    items = collections.defaultdict(set)
    for path, (_, identity) in paths.items():
        items[identity].add(path)
    problems = collections.defaultdict(list)
    operations, handles = {}, set()
    for symbol, entry in entries.items():
        if symbol not in paths:
            problems["fabricated"].append(symbol)
            continue
        kind, identity = paths[symbol]
        operations[identity] = entry
        if kind in WALKED:
            handles.add(identity)
        elif kind in CALLABLE and owner(symbol) in paths:
            handles.add(paths[owner(symbol)][1])
    listed = {}
    for name, members in classes.items():
        for path in members:
            if path not in paths:
                problems["stale"].append(path)
                continue
            identity = paths[path][1]
            if identity in operations:
                problems["operation_listed"].append(path)
            elif listed.setdefault(identity, name) != name:
                problems["conflicting"].append(path)
    subtrees = sorted(((path, name) for name in SUBTREE for path in classes.get(name, ())), reverse=True)
    result = {}

    def resolve(identity, trail=frozenset()):
        if identity in result:
            return result[identity]
        if identity in operations:
            value = "operation"
        elif identity in listed:
            value = listed[identity]
        else:
            value = None
            for root, name in subtrees:
                if all(path.startswith((root + "::", root + ".")) for path in items[identity]):
                    value = name
                    break
            if value is None:
                for path in sorted(items[identity]):
                    kind = paths[path][0]
                    if kind not in MEMBERS or "::" not in path:
                        continue
                    parent = paths.get(owner(path))
                    if parent is None or parent[1] in trail or (kind in CALLABLE and parent[1] in handles):
                        continue
                    inherited = resolve(parent[1], trail | {identity})
                    if inherited is not None:
                        value = "operation-data" if inherited == "operation" else inherited
                        break
        result[identity] = value
        return value

    for identity in items:
        value = resolve(identity)
        kinds = {paths[path][0] for path in items[identity]}
        if value is None:
            problems["unclassified"].append(min(items[identity]))
        elif (value == "namespace") != (kinds <= {"module", "external_module"}) and value not in (
                "operation", "verification"):
            problems["namespace_kind"].append(min(items[identity]))
    return result, {name: sorted(rows) for name, rows in problems.items()}


def check(docs, inventory):
    """Compare a loaded inventory with the compiled surface; return the summary."""
    require(set(CLASSES) == set(coverage.EXPORT_CLASSES), "Export classes differ from the validator")
    paths = surface(docs)
    entries = {symbol: entry["id"] for entry in inventory["entries"] for symbol in entry["symbols"]
               if symbol.startswith("cellar::sdk::")}
    result, found = classify(paths, entries, inventory["surface"]["classes"])
    problems = collections.defaultdict(list, found)
    unclassified = {paths[path][1] for path in problems.pop("unclassified", [])}
    pending = {}
    for path in inventory["surface"]["pending"]:
        # The pending list only shrinks: a classified or removed item leaves it.
        if path not in paths or paths[path][1] not in unclassified or paths[path][1] in pending:
            problems["stale_pending"].append(path)
        else:
            pending[paths[path][1]] = path
    canonical = {}
    for path, (_, identity) in paths.items():
        canonical[identity] = min(path, canonical.get(identity, path))
    new = sorted(canonical[identity] for identity in unclassified - set(pending))
    if new:
        problems["unclassified"] = new
    counts = collections.Counter(value or "pending" for value in result.values())
    return {"exports": len(paths), "items": len(result), "classes": dict(sorted(counts.items())),
            "pending": len(pending), "problems": {name: rows for name, rows in sorted(problems.items()) if rows}}


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("command", choices=["check", "surface"])
    parser.add_argument("--rustdoc", type=Path, required=True,
                        help="directory holding the cellar, cellar_native, cellar_logic and cellar_ltx JSON documents")
    arguments = parser.parse_args()
    try:
        docs = []
        for name in DOCUMENTS:
            with (arguments.rustdoc / f"{name}.json").open("rb") as handle:
                docs.append(json.load(handle))
        if arguments.command == "surface":
            print(json.dumps({path: kind for path, (kind, _) in sorted(surface(docs).items())}, indent=0))
            return 0
        inventory = coverage.load_contracts(
            {name: (coverage.ROOT / coverage.PACKAGE / name).read_bytes() for name in coverage.CONTRACTS},
            coverage.cg17_cases(coverage.ROOT))
        summary = check(docs, inventory)
    except (OSError, ValueError, KeyError, TypeError) as error:
        print(f"primitive exports: {error}", file=sys.stderr)
        return 1
    shown = {name: rows[:20] for name, rows in summary["problems"].items()}
    print(json.dumps({**summary, "problems": {name: {"count": len(summary["problems"][name]), "first": rows}
                                              for name, rows in shown.items()}}, indent=2))
    return 1 if summary["problems"] else 0


if __name__ == "__main__":
    sys.exit(main())
