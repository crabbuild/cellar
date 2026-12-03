# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Synthetic report fixtures exercise refusal, never qualify the runtime."""

import copy
import itertools
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
import unittest.mock

import primitive_coverage as coverage


def leader_events(processes):
    leader, follower, _, standby = processes
    schedule = [("leader-killed", [leader]), ("quorum-refused", [leader, follower]),
                ("follower-caught-up", [follower]), ("voter-replaced", [leader, standby]),
                ("retained-restart", [leader])]
    return [{"sequence": sequence, "kind": kind, "subjects": subjects}
            for sequence, (kind, subjects) in enumerate(schedule, 1)]


class CoverageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory(prefix="cellar-primitive-coverage-")
        cls.addClassCleanup(cls.temp.cleanup)
        cls.root = Path(cls.temp.name)
        cls.revision = "a" * 40
        package = coverage.ROOT / coverage.PACKAGE
        tasks = json.loads((package / "tasks.json").read_bytes())["tasks"]
        cls.cases = {case["name"] for task in tasks if task["id"] == "CG-17" for case in task["test_cases"]}
        cls.contracts = {name: (package / name).read_bytes() for name in coverage.CONTRACTS}
        # Only this synthetic fixture uses a reviewed catalogue. The checked-in
        # partial inventory must refuse even this otherwise complete report.
        cls.inventory = json.loads(cls.contracts["primitive-inventory.json"])
        cls.inventory["status"] = "reviewed"
        cls.inventory["unclassified"] = []
        cls.contracts["primitive-inventory.json"] = cls.encode(cls.inventory)
        cls.inputs = [{"path": path, "sha256": digest} for path, digest in cls.inventory["sdk_roots"].items()]
        cls.guest_files = {name: source.encode() for name, source in coverage.NODE_STORAGE_FILES.items()}
        cls.inputs.extend({"path": source, "sha256": coverage.sha(cls.guest_files[name])}
                          for name, source in coverage.NODE_STORAGE_FILES.items())
        cls.expected = dict(coverage.cells(cls.inventory))
        cls.binaries = {}
        for feature in coverage.FEATURES:
            cls.binaries[feature] = {}
            for role in ("application", "voter", "cli", "test"):
                ident = f"{feature}-{role}"
                data = (coverage.pack_node_storage(cls.guest_files) if ident == "javascript-application"
                        else f"synthetic {feature} {role}".encode())
                cls.binaries[feature][role] = {
                    "id": ident, "role": role, "source_revision": cls.revision, "feature": feature,
                    "artifact": cls.put(f"bin/{ident}", data),
                }
        cls.test_sha = cls.binaries["native"]["test"]["artifact"]["sha256"]
        cls.runs = []
        cls.payload = cls.put("payload.bin", b"known restored bytes")
        for index, (cell, (entry, scenario, case, config, faults)) in enumerate(cls.expected.items()):
            binaries = cls.binaries[config["feature"]]
            process_ids = [f"{n:064x}" for n in range(1, 5 if scenario == "leader" else 6)]
            range_b_voters = process_ids[:3] if scenario == "leader" else process_ids[2:]
            raft = config["backend"] == "cell-group-raft"
            header = {"format": 1, "source_revision": cls.revision, "case": case, "configuration": config}
            observations = {
                **header, "platform": "docker",
                "binaries": {role: binary["artifact"]["sha256"] for role, binary in binaries.items()},
                "groups": [{"history": "range-a/initial", "voters": process_ids[:3], "cells": config["occupancy"]},
                           {"history": "range-b/initial", "voters": range_b_voters, "cells": config["occupancy"]}]
                if raft else [],
                "processes": [{"id": ident, "disk": f"disk-{ident}", "cgroup": f"cgroup-{ident}",
                               "cpu_millis": 1000, "memory_bytes": 3 * 1024**3,
                               "voter_sha256": binaries["voter"]["artifact"]["sha256"]}
                              for ident in process_ids] if raft else [],
                "events": leader_events(process_ids) if scenario == "leader" else
                [{"sequence": number, "kind": kind, "subjects": process_ids}
                 for number, kind in enumerate(sorted(faults), 1)],
            }
            records = []
            for number, symbol in enumerate(entry["symbols"]):
                error = entry["refusals"].get(symbol)
                durable = entry["state"] == "replicated" and number == 0 and error is None
                recorded = {"outcome": "refused" if error else "committed" if durable else "observed",
                            "result_sha256": "b" * 64, "state_sha256": "c" * 64, "error_code": error}
                records.append({"symbol": symbol, "identity": f"original-{index}-{number}",
                                "expected": recorded, "observed": recorded,
                                "proof": config["minimum"] if durable else "none", "duplicate_commits": 0})
            ledger = {**header, "records": records,
                      "payloads": [{"expected_sha256": cls.payload["sha256"], "restored": cls.payload}]
                      if entry["family"] in ("payload", "filesystem", "container") and scenario in ("archive", "disaster")
                      else []}
            test = binaries["test"]["artifact"]["path"]
            run = {"cell": cell, "case": case, "configuration": config,
                   "binaries": {role: binary["id"] for role, binary in binaries.items()},
                   "command": {"argv": [test, case, "--exact", "--test-threads=1", "--nocapture"], "exit_code": 0},
                   "journal": cls.put(f"journals/{index}.jsonl", cls.journal(observations)),
                   "observations": cls.put(f"observations/{index}.json", cls.encode(observations)),
                   "ledger": cls.put(f"ledgers/{index}.json", cls.encode(ledger))}
            run["command"]["output"] = cls.put(f"logs/{index}.log", cls.pass_log(run))
            cls.runs.append(run)

    @staticmethod
    def encode(value):
        return json.dumps(value, separators=(",", ":")).encode()

    @classmethod
    def journal(cls, observations):
        events = [{"Type": "container", "Action": "start", "Actor": {"ID": "a" * 64}}]
        for process in observations["processes"][:1]:
            events.append({"Type": "container", "Action": "create", "Actor": {
                "ID": process["id"], "Attributes": {
                    coverage.ROLE_LABEL: "voter", coverage.EXECUTION_LABEL: "synthetic"}}})
        for event in observations["events"]:
            fault = event["kind"]
            if fault in coverage.RUSTFS_RULES:
                events.append({"Type": "container", "Action": coverage.RUSTFS_RULES[fault],
                               "Actor": {"ID": "b" * 64, "Attributes": {coverage.ROLE_LABEL: "rustfs"}}})
            elif fault == "voter-replaced":
                events.append({"Type": "container", "Action": "start", "Actor": {
                    "ID": event["subjects"][1], "Attributes": {coverage.SLOT_ROLE_LABEL: "standby"}}})
            elif fault in coverage.JOURNAL_RULES:
                _, alternatives = coverage.JOURNAL_RULES[fault]
                for subject in event["subjects"]:
                    for kind, action, attribute, values in alternatives[0]:
                        attrs = {"container": subject, "name": "cprim-synthetic"} if kind == "network" else {}
                        if attribute is not None:
                            attrs[attribute] = sorted(values)[0]
                        events.append({"Type": kind, "Action": action,
                                       "Actor": {"ID": subject, "Attributes": attrs}})
        return b"\n".join(map(cls.encode, events)) + b"\n"

    @classmethod
    def pass_log(cls, run):
        marker = cls.encode({"cell": run["cell"], "source_revision": cls.revision,
                             "configuration": run["configuration"], "observations_sha256": run["observations"]["sha256"],
                             "ledger_sha256": run["ledger"]["sha256"]})
        return (f"\nrunning 1 test\ntest {run['case']} ... cellar_primitive_evidence ".encode() + marker
                + b"\nok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 31 filtered out; finished in 1.00s\n")

    @classmethod
    def put(cls, name, data):
        path = cls.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return {"path": name, "sha256": coverage.sha(data)}

    def report(self):
        return {"format": 1, "status": "acceptance", "source_revision": self.revision,
                "source_inputs_sha256": coverage.source_digest(self.inputs),
                "contracts": {name: coverage.sha(data) for name, data in self.contracts.items()},
                "binaries": [copy.deepcopy(binary) for roles in self.binaries.values() for binary in roles.values()],
                "runs": copy.deepcopy(self.runs)}

    def verify(self, report, contracts=None):
        return coverage.verify_report(self.root, self.put("report.json", self.encode(report)),
                                      contracts or self.contracts, self.cases, self.revision,
                                      self.inputs, self.test_sha)

    def edit_run(self, report, predicate):
        index = next(i for i, run in enumerate(report["runs"]) if predicate(run))
        # Put the changed case first so later valid artifact reads are unnecessary.
        run = report["runs"].pop(index)
        report["runs"].insert(0, run)
        return run

    def mutate_artifact(self, run, role, change):
        value = json.loads((self.root / run[role]["path"]).read_bytes())
        change(value)
        run[role] = self.put(f"changed-{role}.json", self.encode(value))
        run["command"]["output"] = self.put("changed-artifact.log", self.pass_log(run))

    def test_complete_reviewed_fixture(self):
        result = self.verify(self.report())
        self.assertEqual(result["covered_cells"], len(self.expected))

    def test_partial_inventory_cannot_qualify(self):
        contracts = dict(self.contracts)
        contracts["primitive-inventory.json"] = (coverage.ROOT / coverage.PACKAGE / "primitive-inventory.json").read_bytes()
        with self.assertRaisesRegex(coverage.CoverageError, "inventory is incomplete"):
            self.verify(self.report(), contracts)

    def test_final_report_requires_a_hashed_journal_for_every_run(self):
        report = self.report()
        del report["runs"][0]["journal"]
        with self.assertRaisesRegex(coverage.CoverageError, "primitive run"):
            self.verify(report)
        report = self.report()
        report["runs"][0]["journal"]["sha256"] = "0" * 64
        with self.assertRaisesRegex(coverage.CoverageError, "different hash"):
            self.verify(report)

    def test_final_report_replays_physical_faults_in_order(self):
        for scenario, action in (("leader", "kill"), ("shutdown", "die")):
            with self.subTest(scenario=scenario):
                report = self.report()
                run = self.edit_run(report, lambda run: f"/{scenario}/" in run["cell"])
                entries = (self.root / run["journal"]["path"]).read_bytes().splitlines()
                without_fault = [entry for entry in entries if json.loads(entry)["Action"] != action]
                run["journal"] = self.put("missing-fault.jsonl", b"\n".join(without_fault))
                with self.assertRaisesRegex(coverage.CoverageError, "Docker journal lacks"):
                    self.verify(report)
        report = self.report()
        run = self.edit_run(report, lambda run: "/leader/" in run["cell"])
        entries = (self.root / run["journal"]["path"]).read_bytes().splitlines()
        run["journal"] = self.put("reordered-faults.jsonl", b"\n".join(reversed(entries)))
        with self.assertRaisesRegex(coverage.CoverageError, "Docker journal lacks"):
            self.verify(report)

    def test_removing_a_required_cell_never_redefines_applicability(self):
        for fragment in ("queue/leader", "/extents/", "/unmanaged/", "/s3/", "/python/", "/javascript/",
                         "/native-no-default/", "/mixed/", "/2/axum/", "/cli/", "/admin/", "/rustfs", "/container"):
            with self.subTest(fragment=fragment):
                report = self.report()
                run = self.edit_run(report, lambda row: fragment in row["cell"])
                report["runs"].remove(run)
                with self.assertRaisesRegex(coverage.CoverageError, "Missing 1 mandatory"):
                    self.verify(report)

    def test_duplicate_cell_and_backend_substitution_refuse(self):
        report = self.report()
        report["runs"][-1] = report["runs"][0]
        with self.assertRaisesRegex(coverage.CoverageError, "duplicate primitive coverage"):
            self.verify(report)
        report = self.report()
        report["runs"][0]["configuration"]["backend"] = "bucket"
        with self.assertRaisesRegex(coverage.CoverageError, "Mislabeled"):
            self.verify(report)

    def test_report_and_binary_provenance_are_checked(self):
        report = self.report()
        report["source_inputs_sha256"] = "0" * 64
        with self.assertRaisesRegex(coverage.CoverageError, "contract digests differ"):
            self.verify(report)
        report = self.report()
        report["binaries"][0]["source_revision"] = "d" * 40
        with self.assertRaisesRegex(coverage.CoverageError, "mixed-source"):
            self.verify(report)
        report = self.report()
        report["binaries"][0]["artifact"]["sha256"] = "0" * 64
        with self.assertRaisesRegex(coverage.CoverageError, "artifact hash mismatch"):
            self.verify(report)

    def test_node_storage_report_checks_package_bytes_against_source(self):
        report = self.report()
        self.edit_run(report, lambda run: run["cell"].startswith(coverage.NODE_STORAGE_ENTRY + "/"))
        application = next(binary for binary in report["binaries"] if binary["id"] == "javascript-application")
        altered = coverage.pack_node_storage({**self.guest_files, "app.mjs": b"different program"})
        application["artifact"] = self.put("bin/altered-application.tar", altered)
        with self.assertRaisesRegex(coverage.CoverageError, "package differs from committed source"):
            self.verify(report)

        application["artifact"] = self.binaries["javascript"]["voter"]["artifact"]
        with self.assertRaisesRegex(coverage.CoverageError, "must be a separate voter package"):
            self.verify(report)

        canonical = coverage.pack_node_storage(self.guest_files)
        application["artifact"] = self.put("bin/noncanonical-application.tar", canonical + b"extra")
        with self.assertRaisesRegex(coverage.CoverageError, "Noncanonical Node storage package archive"):
            self.verify(report)

    def test_skipped_failed_and_zero_selected_tests_refuse(self):
        for outcome in (b"running 0 tests\n", b"running 1 test\ntest x ... ignored\n", b"running 1 test\ntest x ... FAILED\n"):
            with self.subTest(outcome=outcome):
                report = self.report()
                report["runs"][0]["command"]["output"] = self.put("wrong-test.log", outcome)
                with self.assertRaisesRegex(coverage.CoverageError, "exactly one|exact required"):
                    self.verify(report)

    def test_passed_log_cannot_be_reused_for_a_different_configuration(self):
        report = self.report()
        first = report["runs"][0]
        other = next(run for run in report["runs"] if run["case"] == first["case"]
                     and run["configuration"]["image"] == "extents")
        first["command"]["output"] = other["command"]["output"]
        with self.assertRaisesRegex(coverage.CoverageError, "artifact provenance"):
            self.verify(report)

    def test_missing_fault_and_partial_erasure_refuse(self):
        report = self.report()
        run = self.edit_run(report, lambda row: "/leader/" in row["cell"])
        self.mutate_artifact(run, "observations", lambda value: value["events"].pop())
        with self.assertRaisesRegex(coverage.CoverageError, "Missing physical fault"):
            self.verify(report)
        report = self.report()
        run = self.edit_run(report, lambda row: "/disaster/" in row["cell"])
        self.mutate_artifact(run, "observations", lambda value: next(event for event in value["events"]
                             if event["kind"] == "voter-disk-erased")["subjects"].pop())
        with self.assertRaisesRegex(coverage.CoverageError, "omits source voter"):
            self.verify(report)

    def test_development_observations_cannot_qualify(self):
        report = self.report()
        run = self.edit_run(report, lambda row: "/leader/" in row["cell"])
        self.mutate_artifact(run, "observations", lambda value: value.update(platform="development"))
        with self.assertRaisesRegex(coverage.CoverageError, "Only constrained Docker observations"):
            self.verify(report)

    def test_missing_api_wrong_result_and_weaker_proof_refuse(self):
        for change, expected in (
                (lambda value: value["records"].pop(), "omits or substitutes public"),
                (lambda value: value["records"][0]["observed"].update(result_sha256="0" * 64), "outcome mismatch"),
                (lambda value: value["records"][0].update(proof="quorum"), "required durability proof")):
            report = self.report()
            run = self.edit_run(report, lambda row: row["cell"].startswith("cell-storage/retry/")
                                and row["configuration"]["minimum"] == "s3")
            self.mutate_artifact(run, "ledger", change)
            with self.assertRaisesRegex(coverage.CoverageError, expected):
                self.verify(report)

    def test_documented_refusal_is_a_typed_result_not_omitted_coverage(self):
        report = self.report()
        run = self.edit_run(report, lambda row: row["cell"].startswith("sql-binding/retry/"))

        def wrong_refusal(ledger):
            row = next(row for row in ledger["records"] if row["symbol"].endswith("Database::dump"))
            row["expected"]["error_code"] = row["observed"]["error_code"] = "UnsupportedCapability"

        self.mutate_artifact(run, "ledger", wrong_refusal)
        with self.assertRaisesRegex(coverage.CoverageError, "Documented primitive refusal changed"):
            self.verify(report)

    def test_payload_metadata_cannot_substitute_for_bytes(self):
        report = self.report()
        run = self.edit_run(report, lambda row: row["cell"].startswith("blob/disaster/"))
        self.mutate_artifact(run, "ledger", lambda value: value.update(payloads=[]))
        with self.assertRaisesRegex(coverage.CoverageError, "requires restored bytes"):
            self.verify(report)
        report = self.report()
        run = self.edit_run(report, lambda row: row["cell"].startswith("blob/disaster/"))
        wrong = self.put("different-payload.bin", b"wrong restored bytes")
        self.mutate_artifact(run, "ledger", lambda value: value["payloads"][0].update(restored=wrong))
        with self.assertRaisesRegex(coverage.CoverageError, "payload bytes differ"):
            self.verify(report)

    def test_catalog_cannot_drop_family_axis_or_provider(self):
        for name, change, expected in (
                ("primitive-inventory.json", lambda obj: obj.update(entries=[entry for entry in obj["entries"]
                                                                           if entry["family"] != "queue"]), "family"),
                ("primitive-coverage-requirements.json", lambda obj: obj["axes"]["image"].remove("extents"), "axes"),
                ("primitive-inventory.json", lambda obj: next(entry for entry in obj["entries"]
                                                              if entry["id"] == "container").update(provider="none"), "provider")):
            contracts = dict(self.contracts)
            value = json.loads(contracts[name])
            change(value)
            contracts[name] = self.encode(value)
            with self.assertRaisesRegex(coverage.CoverageError, expected):
                coverage.load_contracts(contracts, self.cases)

    def test_adapter_symbols_require_their_exact_owner_and_family(self):
        for change, expected in (
                (lambda entry: entry["symbols"].append("unrelated::ControllerProvider"), "qualified public API"),
                (lambda entry: entry["owners"].remove("crates/cellar-container/lib.rs"), "owning family/module"),
                (lambda entry: entry.update(family="other"), "owning family/module")):
            contracts = dict(self.contracts)
            value = json.loads(contracts["primitive-inventory.json"])
            change(next(entry for entry in value["entries"] if entry["id"] == "container"))
            contracts["primitive-inventory.json"] = self.encode(value)
            with self.assertRaisesRegex(coverage.CoverageError, expected):
                coverage.load_contracts(contracts, self.cases)

    def test_language_entries_cannot_shrink_scope_or_substitute_native_symbols(self):
        for name, change, expected in (
                ("primitive-inventory.json", lambda obj: obj["entries"].pop(), "hybrid language inventory"),
                ("primitive-coverage-requirements.json",
                 lambda obj: obj["language_scenarios"]["filesystem"].remove("archive"), "hybrid language fault schedule"),
                ("primitive-inventory.json",
                 lambda obj: obj["entries"][-1]["symbols"].append("cellar::sdk::Storage::sql_cursor"),
                 "qualified public API"),
                ("primitive-inventory.json",
                 lambda obj: obj["entries"][-1]["paths"].append("axum"), "language primitive applicability")):
            with self.subTest(expected=expected):
                contracts = dict(self.contracts)
                value = json.loads(contracts[name])
                change(value)
                contracts[name] = self.encode(value)
                with self.assertRaisesRegex(coverage.CoverageError, expected):
                    coverage.load_contracts(contracts, self.cases)

    def test_unclassified_exports_keep_the_inventory_partial(self):
        source = json.loads((coverage.ROOT / coverage.PACKAGE / "primitive-inventory.json").read_bytes())
        symbol = next(entry["symbols"][0] for entry in self.inventory["entries"])
        for change, expected in (
                (lambda value: value.update(status="reviewed", unclassified=["cellar::sdk::Unreviewed"]),
                 "Reviewed inventory retains unclassified"),
                (lambda value: value.update(unclassified=[symbol]), "also classified"),
                (lambda value: value.update(unclassified=["cellar::sdk::b", "cellar::sdk::a"]), "unclassified export"),
                (lambda value: value.update(unclassified=["cellar::sdk::a", "cellar::sdk::a"]), "unclassified export"),
                (lambda value: value.update(unclassified=["unrelated::Api"]), "unclassified export"),
                (lambda value: value.pop("unclassified"), "inventory fields")):
            contracts = dict(self.contracts)
            value = copy.deepcopy(source)
            change(value)
            contracts["primitive-inventory.json"] = self.encode(value)
            with self.assertRaisesRegex(coverage.CoverageError, expected):
                coverage.load_contracts(contracts, self.cases)

    def test_component_owner_catalog_remains_bounded(self):
        for count in (64, 65):
            contracts = dict(self.contracts)
            inventory = json.loads(contracts["primitive-inventory.json"])
            entry = next(entry for entry in inventory["entries"] if entry["id"] == "container")
            entry["owners"].extend(f"crates/owner_{index}.rs"
                                   for index in range(count - len(entry["owners"])))
            contracts["primitive-inventory.json"] = self.encode(inventory)
            if count == 64:
                coverage.load_contracts(contracts, self.cases)
            else:
                with self.assertRaisesRegex(coverage.CoverageError, "Invalid primitive owners length"):
                    coverage.load_contracts(contracts, self.cases)

    def test_sdk_root_change_requires_catalog_review(self):
        root = self.root / "source"
        package = root / coverage.PACKAGE
        package.mkdir(parents=True)
        source_package = coverage.ROOT / coverage.PACKAGE
        (package / "tasks.json").write_bytes((source_package / "tasks.json").read_bytes())
        inventory = copy.deepcopy(self.inventory)
        for path in inventory["sdk_roots"]:
            self.put(f"source/{path}", b"pub use existing::Api;\n")
            inventory["sdk_roots"][path] = coverage.sha(b"pub use existing::Api;\n")
        for entry in inventory["entries"]:
            for owner in entry["owners"]:
                if not (root / owner).exists():
                    self.put(f"source/{owner}", b"synthetic owner\n")
        for name, data in self.contracts.items():
            (package / name).write_bytes(self.encode(inventory) if name == "primitive-inventory.json" else data)
        coverage.check_catalog(root)
        self.put("source/crates/cellar/sdk.rs", b"pub use existing::Api;\npub use new::Api;\n")
        with self.assertRaisesRegex(coverage.CoverageError, "SDK root changed"):
            coverage.check_catalog(root)


class Rustdoc:
    """A small crate in the pinned rustdoc JSON format; fields the audit ignores are omitted."""

    def __init__(self, crate, triple="x86_64-unknown-linux-gnu"):
        self.crate, self.triple = crate, triple
        self.index, self.paths, self.external = {}, {}, {}
        self.ids = itertools.count(1)
        self.root = self.add(None, crate, {"module": {"is_crate": True, "items": [], "is_stripped": False}}, [crate])

    def add(self, parent, name, inner, path=None, visibility="public", hidden=False):
        ident = next(self.ids)
        self.index[str(ident)] = {"id": ident, "crate_id": 0, "name": name, "visibility": visibility,
                                  "attrs": [{"other": "#[doc(hidden)]"}] if hidden else [], "inner": inner}
        if parent is not None:
            self.index[str(parent)]["inner"]["module"]["items"].append(ident)
        if path is not None:
            self.paths[str(ident)] = {"crate_id": 0, "path": path, "kind": next(iter(inner))}
        return ident

    def path(self, ident):
        return self.paths[str(ident)]["path"]

    def module(self, parent, name, **options):
        inner = {"module": {"is_crate": False, "items": [], "is_stripped": False}}
        return self.add(parent, name, inner, self.path(parent) + [name], **options)

    def function(self, parent, name, **options):
        return self.add(parent, name, {"function": {}}, self.path(parent) + [name], **options)

    def implementation(self, owner, methods, trait=None):
        items = [self.add(None, method, {"function": {}}) for method in methods]
        block = self.add(None, None, {"impl": {"trait": trait, "blanket_impl": None, "is_synthetic": False,
                                                "is_negative": False, "items": items}}, visibility="default")
        self.index[str(owner)]["inner"][next(iter(self.index[str(owner)]["inner"]))]["impls"].append(block)
        return items

    def struct(self, parent, name, methods=(), fields=(), **options):
        fields = [self.add(None, field, {"struct_field": {}}) for field in fields]
        inner = {"struct": {"kind": {"plain": {"fields": fields, "has_stripped_fields": False}}, "impls": []}}
        ident = self.add(parent, name, inner, self.path(parent) + [name], **options)
        self.implementation(ident, methods)
        return ident

    def enum(self, parent, name, variants):
        variants = [self.add(None, variant, {"variant": {"kind": "plain", "discriminant": None}})
                    for variant in variants]
        return self.add(parent, name, {"enum": {"variants": variants, "impls": []}}, self.path(parent) + [name])

    def trait(self, parent, name, methods):
        items = [self.add(None, method, {"function": {}}, visibility="default") for method in methods]
        return self.add(parent, name, {"trait": {"items": items, "implementations": []}}, self.path(parent) + [name])

    def use(self, parent, source, name, target, glob=False, **options):
        inner = {"use": {"source": source, "name": name, "id": target, "is_glob": glob}}
        return self.add(parent, None, inner, **options)

    def foreign(self, other, ident):
        """Reference another crate's item as rustdoc does: a `paths` summary only."""
        crate_id = next((key for key, value in self.external.items() if value["name"] == other.crate),
                        str(len(self.external) + 1))
        self.external[crate_id] = {"name": other.crate, "html_root_url": None}
        local = next(self.ids)
        self.paths[str(local)] = {"crate_id": int(crate_id), "path": other.path(ident),
                                  "kind": other.paths[str(ident)]["kind"]}
        return local

    def json(self):
        return {"format_version": coverage.RUSTDOC_FORMAT, "root": self.root, "crate_version": "0.1.0",
                "includes_private": False, "index": copy.deepcopy(self.index), "paths": copy.deepcopy(self.paths),
                "external_crates": copy.deepcopy(self.external),
                "target": {"triple": self.triple, "target_features": []}}


class ExportAuditTests(unittest.TestCase):
    """Synthetic rustdoc fixtures exercise the export walker; CI audits the real build."""

    SYMBOLS = {
        "storage": ["cellar::sdk::Storage", "cellar::sdk::Storage::get", "cellar::sdk::Storage::put",
                    "cellar::sdk::Cell", "cellar::sdk::Cell::invoke", "cellar::sdk::Invocation",
                    "cellar::sdk::queue", "cellar::sdk::queue::Producer", "cellar::sdk::queue::Producer::send",
                    "cellar::sdk::install_hook"],
        "codecs": ["cellar::sdk::primitives", "cellar::sdk::primitives::web", "cellar::sdk::web",
                   "cellar::sdk::web::Request", "cellar::sdk::web::Request::new", "cellar::sdk::web::Request::url"],
        "container": ["cellar_container::ControllerProvider", "cellar_container::ControllerProvider::new",
                      "cellar_container::controller", "cellar_container::controller::Reply"],
    }

    def setUp(self):
        self.native = Rustdoc("cellar_native")
        web = self.native.module(self.native.root, "web")
        self.request = self.native.struct(web, "Request", methods=("new", "url"))
        self.cellar = Rustdoc("cellar")
        application = self.cellar.module(self.cellar.root, "application")
        self.storage = self.cellar.struct(application, "Storage", methods=("get", "put"), fields=("limit",))
        self.cellar.implementation(self.storage, ("fmt",), trait={"path": "Debug", "id": 0, "args": None})
        self.invocation = self.cellar.enum(application, "Invocation", ("Fetch", "Queue"))
        self.cellar.trait(application, "Cell", ("invoke",))
        self.cellar.function(application, "install_hook", hidden=True)
        self.cellar.function(application, "private_helper", visibility="crate")
        self.queue = self.cellar.module(application, "queue")
        self.cellar.struct(self.queue, "Producer", methods=("send",))
        self.sdk = self.cellar.module(self.cellar.root, "sdk")
        self.application = application
        self.cellar.use(self.sdk, "crate::application", "application", application, glob=True)
        self.cellar.use(self.sdk, "cellar_native", "primitives", self.cellar.foreign(self.native, self.native.root))
        self.cellar.use(self.sdk, "cellar_native::web", "web", self.cellar.foreign(self.native, web))
        self.container = Rustdoc("cellar_container")
        provider = self.container.struct(self.container.root, "ControllerProvider", methods=("new",))
        controller = self.container.module(self.container.root, "controller")
        reply = self.container.struct(controller, "Reply")
        self.container.use(self.container.root, "controller::Reply", "Reply", reply, visibility="crate")
        self.provider = provider
        self.logic, self.ltx = Rustdoc("cellar_logic"), Rustdoc("cellar_ltx")
        self.inventory = {"entries": [{"id": key, "symbols": list(symbols)} for key, symbols in self.SYMBOLS.items()],
                          "unclassified": []}

    def docs(self):
        return {doc.crate: doc.json() for doc in (self.cellar, self.container, self.native, self.logic, self.ltx)}

    def audit(self, inventory=None, modes=None):
        docs = self.docs()
        modes = modes or {}
        return coverage.audit_exports(inventory or self.inventory, lambda mode: modes.get(mode, docs))

    def classify(self, *symbols):
        inventory = copy.deepcopy(self.inventory)
        inventory["entries"][0]["symbols"].extend(symbols)
        return inventory

    def test_compiled_exports_match_the_classified_inventory(self):
        result = self.audit()
        self.assertEqual(result["unclassified_exports"], 0)
        self.assertEqual(result["classified_required_symbols"], sum(map(len, self.SYMBOLS.values())))
        self.assertEqual(set(result["modes"]), set(coverage.EXPORT_MODES))
        exports = coverage.ExportGraph(self.docs()).exports()
        # Private items and trait impls add no names; fields and variants are optional.
        self.assertNotIn("cellar::sdk::private_helper", exports)
        self.assertNotIn("cellar::sdk::Storage::fmt", exports)
        self.assertFalse(exports["cellar::sdk::Storage::limit"]["required"])
        self.assertFalse(exports["cellar::sdk::Invocation::Fetch"]["required"])
        self.assertTrue(exports["cellar::sdk::install_hook"]["hidden"])

    def test_added_export_refuses(self):
        for add in (lambda: self.cellar.implementation(self.storage, ("delete",)),
                    lambda: self.cellar.struct(self.application, "Alarm"),
                    lambda: self.native.function(self.native.root, "digest")):
            with self.subTest(add=add):
                self.setUp()
                add()
                with self.assertRaisesRegex(coverage.CoverageError, r"Unclassified compiled exports \(1\)"):
                    self.audit()

    def test_removed_export_refuses(self):
        block = self.cellar.index[str(self.storage)]["inner"]["struct"]["impls"][0]
        self.cellar.index[str(block)]["inner"]["impl"]["items"].pop()
        with self.assertRaisesRegex(coverage.CoverageError,
                                    r"absent from the compiled exports \(1\):\n  cellar::sdk::Storage::put"):
            self.audit()

    def test_renamed_export_refuses_both_names(self):
        method = self.cellar.index[str(self.storage)]["inner"]["struct"]["impls"][0]
        put = self.cellar.index[str(method)]["inner"]["impl"]["items"][1]
        self.cellar.index[str(put)]["name"] = "insert"
        with self.assertRaises(coverage.CoverageError) as refused:
            self.audit()
        self.assertIn("absent from the compiled exports (1):\n  cellar::sdk::Storage::put", str(refused.exception))
        self.assertIn("Unclassified compiled exports (1):\n  cellar::sdk::Storage::insert", str(refused.exception))

    def test_aliased_export_refuses_until_classified(self):
        self.cellar.use(self.sdk, "crate::application::Storage", "Store", self.storage)
        with self.assertRaisesRegex(coverage.CoverageError, r"exports \(1\):\n  cellar::sdk::Store$"):
            self.audit()
        # Members stay under the type's own name, so the alias adds one symbol.
        self.assertEqual(self.audit(self.classify("cellar::sdk::Store"))["unclassified_exports"], 0)
        self.setUp()
        self.cellar.use(self.sdk, "crate::application::queue", "jobs", self.queue)
        with self.assertRaisesRegex(coverage.CoverageError, r"Unclassified compiled exports \(1\):\n  cellar::sdk::jobs$"):
            self.audit()
        self.setUp()
        self.container.use(self.container.root, "cellar_native::web::Request", "Request",
                           self.container.foreign(self.native, self.request))
        with self.assertRaisesRegex(coverage.CoverageError, r"\(1\):\n  cellar_container::Request$"):
            self.audit()

    def test_explicit_names_shadow_glob_imports(self):
        producer = self.cellar.index[str(self.queue)]["inner"]["module"]["items"][0]
        self.cellar.use(self.sdk, "crate::application::queue::Producer", "Storage", producer)
        with self.assertRaises(coverage.CoverageError) as refused:
            self.audit()
        self.assertIn("cellar::sdk::Storage::get\n  cellar::sdk::Storage::put", str(refused.exception))

    def test_hidden_glob_and_module_exports_are_compiled_names(self):
        for add, symbol in ((lambda: self.cellar.function(self.application, "reset_for_tests", hidden=True),
                             "cellar::sdk::reset_for_tests"),
                            (lambda: self.cellar.module(self.queue, "internal", hidden=True), "cellar::sdk::queue::internal"),
                            (lambda: self.cellar.function(self.cellar.root, "unrelated"), None)):
            with self.subTest(symbol=symbol):
                self.setUp()
                add()
                if symbol is None:
                    self.audit()
                    continue
                with self.assertRaisesRegex(coverage.CoverageError, f"exports \\(1\\):\n  {symbol}$"):
                    self.audit()

    def test_members_use_the_canonical_public_path(self):
        inventory = copy.deepcopy(self.inventory)
        codecs = inventory["entries"][1]["symbols"]
        codecs[codecs.index("cellar::sdk::web::Request::new")] = "cellar::sdk::primitives::web::Request::new"
        with self.assertRaises(coverage.CoverageError) as refused:
            self.audit(inventory)
        self.assertIn("absent from the compiled exports (1):\n  cellar::sdk::primitives::web::Request::new",
                      str(refused.exception))
        self.assertIn("Unclassified compiled exports (1):\n  cellar::sdk::web::Request::new", str(refused.exception))

    def test_naming_one_variant_requires_the_whole_enum(self):
        with self.assertRaisesRegex(coverage.CoverageError, r"\(1\):\n  cellar::sdk::Invocation::Queue$"):
            self.audit(self.classify("cellar::sdk::Invocation::Fetch"))
        self.audit(self.classify("cellar::sdk::Invocation::Fetch", "cellar::sdk::Invocation::Queue",
                                 "cellar::sdk::Storage::limit"))

    def test_feature_modes_must_compile_the_same_exports(self):
        docs = self.docs()
        self.cellar.implementation(self.storage, ("debug_dump",))
        mixed = self.docs()
        with self.assertRaisesRegex(coverage.CoverageError, r"differ in mixed.*\n  cellar::sdk::Storage::debug_dump"):
            coverage.audit_exports(self.inventory, lambda mode: mixed if mode == "mixed" else docs)

    def test_unclassified_list_must_equal_the_audit(self):
        self.cellar.implementation(self.storage, ("delete",))
        inventory = copy.deepcopy(self.inventory)
        inventory["unclassified"] = ["cellar::sdk::Storage::delete"]
        self.assertEqual(self.audit(inventory)["unclassified_exports"], 1)
        for pending, expected in ((["cellar::sdk::Storage::delete", "cellar::sdk::Storage::gone"], "absent exports \\(1\\)"),
                                  (["cellar::sdk::Storage::delete", "cellar::sdk::Storage::limit"], "optional"),
                                  ([], r"Unclassified compiled exports \(1\)")):
            with self.subTest(pending=pending):
                inventory["unclassified"] = pending
                with self.assertRaisesRegex(coverage.CoverageError, expected):
                    self.audit(inventory)
        inventory = self.classify("cellar::sdk::Storage::delete")
        inventory["unclassified"] = ["cellar::sdk::Storage::delete"]
        with self.assertRaisesRegex(coverage.CoverageError, "names classified"):
            self.audit(inventory)

    def test_rustdoc_inputs_are_compiler_output_for_every_crate_and_mode(self):
        data = self.docs()
        encoded = json.dumps(data["cellar"]).encode()
        self.assertEqual(coverage.read_rustdoc(encoded, "cellar")["root"], self.cellar.root)
        for change, expected in ((lambda doc: doc.update(format_version=coverage.RUSTDOC_FORMAT - 1), "Unreviewed"),
                                 (lambda doc: doc.update(includes_private=True), "private items"),
                                 (lambda doc: doc.pop("target"), "tables"),
                                 (lambda doc: doc.update(root=self.sdk), "does not document crate")):
            with self.subTest(expected=expected):
                doc = copy.deepcopy(data["cellar"])
                change(doc)
                with self.assertRaisesRegex(coverage.CoverageError, expected):
                    coverage.read_rustdoc(json.dumps(doc).encode(), "cellar")
        with self.assertRaisesRegex(coverage.CoverageError, "Incomplete native rustdoc crates"):
            coverage.audit_exports(self.inventory, lambda mode: {k: v for k, v in data.items() if k != "cellar_ltx"})
        macos = Rustdoc("cellar_ltx", "aarch64-apple-darwin").json()
        with self.assertRaisesRegex(coverage.CoverageError, "Mixed rustdoc targets"):
            coverage.audit_exports(self.inventory, lambda mode: {**data, "cellar_ltx": macos})
        egress = Rustdoc("cellar_egress")
        self.cellar.use(self.sdk, "cellar_egress::Helper", "Helper",
                        self.cellar.foreign(egress, egress.function(egress.root, "Helper")))
        with self.assertRaisesRegex(coverage.CoverageError, "Cellar crate lacks rustdoc JSON: cellar_egress"):
            self.audit()

    def test_generation_exposes_unstable_options_only_to_rustdoc(self):
        with tempfile.TemporaryDirectory(prefix="cellar-export-generation-") as scratch:
            scratch = Path(scratch)
            sysroot, tools, target = scratch / "sysroot", scratch / "bin", scratch / "target"
            (sysroot / "bin").mkdir(parents=True)
            tools.mkdir()
            log = scratch / "calls.jsonl"
            docs = self.docs()
            (scratch / "docs.json").write_text(json.dumps(docs))
            stub = f"#!{sys.executable}\nimport json, os, sys\n"
            (sysroot / "bin" / "rustdoc").write_text(
                stub + f"open({str(log)!r}, 'a').write(json.dumps({{'tool': 'rustdoc', 'bootstrap': "
                       f"os.environ.get('RUSTC_BOOTSTRAP'), 'args': sys.argv[1:]}}) + '\\n')\n")
            (tools / "rustc").write_text(stub + f"print({str(sysroot)!r})\n")
            (tools / "cargo").write_text(stub + f"""
from pathlib import Path
import subprocess
if sys.argv[1] == "metadata":
    print(json.dumps({{"target_directory": {str(target)!r}}}))
    sys.exit(0)
open({str(log)!r}, "a").write(json.dumps({{"tool": "cargo", "args": sys.argv[1:],
    "bootstrap": os.environ.get("RUSTC_BOOTSTRAP"), "flags": os.environ.get("RUSTDOCFLAGS"),
    "encoded": os.environ.get("CARGO_ENCODED_RUSTDOCFLAGS")}}) + "\\n")
subprocess.run([os.environ["RUSTDOC"], "-vV"], check=True)
docs = json.loads(Path({str(scratch / "docs.json")!r}).read_text())
(Path({str(target)!r}) / "doc").mkdir(parents=True, exist_ok=True)
for crate, doc in docs.items():
    (Path({str(target)!r}) / "doc" / (crate + ".json")).write_text(json.dumps(doc))
""")
            for tool in (sysroot / "bin" / "rustdoc", tools / "rustc", tools / "cargo"):
                tool.chmod(0o755)
            environment = {"PATH": f"{tools}{os.pathsep}{os.environ['PATH']}", "RUSTC_BOOTSTRAP": "1",
                           "CARGO_ENCODED_RUSTDOCFLAGS": "-Dwarnings"}
            with unittest.mock.patch.dict(os.environ, environment):
                coverage.generate_rustdoc(scratch, scratch / "out")
            calls = [json.loads(line) for line in log.read_text().splitlines()]
            cargo = [call for call in calls if call["tool"] == "cargo"]
            self.assertEqual([call["args"] for call in cargo],
                             [coverage.rustdoc_command(flags)[1:] for flags in coverage.EXPORT_MODES.values()])
            self.assertEqual({(call["bootstrap"], call["flags"], call["encoded"]) for call in cargo},
                             {(None, " ".join(coverage.RUSTDOC_FLAGS), None)})
            self.assertEqual({call["bootstrap"] for call in calls if call["tool"] == "rustdoc"}, {"1"})
            for mode in coverage.EXPORT_MODES:
                self.assertEqual(coverage.rustdoc_loader(scratch / "out")(mode)["cellar"]["root"], self.cellar.root)


class RunCheckTests(unittest.TestCase):
    """One synthetic run's artifacts; this checks the format, never a runtime."""

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="cellar-primitive-run-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        package = coverage.ROOT / coverage.PACKAGE
        tasks = json.loads((package / "tasks.json").read_bytes())["tasks"]
        cases = {case["name"] for task in tasks if task["id"] == "CG-17" for case in task["test_cases"]}
        contracts = {name: (package / name).read_bytes() for name in coverage.CONTRACTS}
        expected = coverage.cells(coverage.load_contracts(contracts, cases))
        self.cell, (self.entry, self.scenario, case, self.config, faults) = next(
            (cell, value) for cell, value in expected
            if value[0]["state"] == "replicated" and value[1] == "leader"
            and value[3]["backend"] == "cell-group-raft" and value[0]["family"] not in ("payload", "filesystem", "container"))
        self.revision = "d" * 40
        voter = "e" * 64
        processes = [{"id": f"{n:064x}", "disk": f"disk-{n}", "cgroup": f"cgroup-{n}", "cpu_millis": 1000,
                      "memory_bytes": 1024**3, "voter_sha256": voter} for n in range(1, 5)]
        ids = [process["id"] for process in processes]
        self.context = {"format": 1, "platform": "docker", "cell": self.cell, "entry": self.entry["id"],
                        "scenario": self.scenario, "case": case, "source_revision": self.revision,
                        "configuration": self.config, "faults": sorted(faults), "processes": processes,
                        "artifact_prefix": "runs/0",
                        "binaries": {"application": "a" * 64, "cli": "b" * 64, "test": "c" * 64, "voter": voter}}
        header = {"format": 1, "source_revision": self.revision, "case": case, "configuration": self.config}
        self.observations = {**header, "platform": "docker", "binaries": self.context["binaries"],
                             "processes": processes,
                             "groups": [{"history": history, "voters": ids[:3], "cells": self.config["occupancy"]}
                                        for history in ("range-a", "range-b")],
                             "events": leader_events(ids)}
        # Docker's own record of each physical fault, in the observed order.
        self.journal = [self.event("container", "create", ids[0], **{
            coverage.ROLE_LABEL: "voter", coverage.EXECUTION_LABEL: "synthetic"})]
        self.journal += [line for event in self.observations["events"] for subject in event["subjects"]
                         for line in self.actions(event["kind"], subject)]
        records = []
        for number, symbol in enumerate(self.entry["symbols"]):
            error = self.entry["refusals"].get(symbol)
            durable = number == 0 and error is None
            outcome = {"outcome": "refused" if error else "committed" if durable else "observed",
                       "result_sha256": "1" * 64, "state_sha256": "2" * 64, "error_code": error}
            records.append({"symbol": symbol, "identity": f"op-{number}", "expected": outcome, "observed": outcome,
                            "proof": self.config["minimum"] if durable else "none", "duplicate_commits": 0})
        self.ledger = {**header, "records": records, "payloads": []}

    @staticmethod
    def event(kind, action, subject, **attributes):
        """One `docker events --format '{{json .}}'` line."""
        if kind == "network":
            actor = {"ID": "f" * 64, "Attributes": {"container": subject, "name": "cprim-synthetic", **attributes}}
        else:
            actor = {"ID": subject, "Attributes": {"image": "sha256:" + "9" * 64, **attributes}}
        return json.dumps({"Type": kind, "Action": action, "Actor": actor, "scope": "local",
                           "time": 1, "timeNano": 1})

    def actions(self, fault, subject):
        if fault == "voter-replaced":
            standby = self.observations["processes"][3]["id"]
            return [self.event("container", "start", subject, **{coverage.SLOT_ROLE_LABEL: "standby"})] if subject == standby else []
        canonical = {
            "follower-caught-up": [("container", "start", {})],
            "leader-killed": [("container", "kill", {"signal": "9"}), ("container", "die", {"exitCode": "137"})],
            "quorum-refused": [("network", "disconnect", {})],
            "retained-restart": [("container", "start", {})],
        }
        return [self.event(kind, action, subject, **attributes)
                for kind, action, attributes in canonical.get(fault, [])]

    def check(self, marker=None, journal=True, development=False):
        directory = self.root / self.context["artifact_prefix"]
        directory.mkdir(parents=True, exist_ok=True)
        observed = json.dumps(self.observations).encode()
        recorded = json.dumps(self.ledger).encode()
        (directory / "observations.json").write_bytes(observed)
        (directory / "ledger.json").write_bytes(recorded)
        marker = marker or {"cell": self.cell, "source_revision": self.revision, "configuration": self.config,
                            "observations_sha256": coverage.sha(observed), "ledger_sha256": coverage.sha(recorded)}
        (self.root / "context.json").write_text(json.dumps(self.context))
        (self.root / "output.log").write_text(f"running 1 test\ncellar_primitive_evidence {json.dumps(marker)}\n")
        (self.root / "journal.jsonl").write_text("".join(f"{line}\n" for line in self.journal))
        return coverage.check_run(self.root, self.root / "context.json", self.root / "output.log",
                                  journal_path=self.root / "journal.jsonl" if journal else None,
                                  development=development)

    def test_complete_run_passes(self):
        result = self.check()
        self.assertEqual((result["cell"], result["platform"], result["records"]),
                         (self.cell, "docker", len(self.entry["symbols"])))

    def test_interrupted_partial_commit_requires_checkpoint_count_and_proof(self):
        success = next(row for row in self.ledger["records"] if row["expected"]["outcome"] == "committed")
        outcome = {**success["expected"], "outcome": "interrupted", "error_code": "Interrupted",
                   "checkpoints": 1}
        interrupted = {**success, "identity": "original-interrupted-command",
                       "expected": outcome, "observed": dict(outcome)}
        self.ledger["records"].append(interrupted)
        self.check()

        interrupted["observed"]["checkpoints"] = True
        with self.assertRaisesRegex(coverage.CoverageError, "nonzero committed checkpoint count"):
            self.check()
        interrupted["observed"]["checkpoints"] = 1
        for count in (0, -1, 2**64):
            interrupted["expected"]["checkpoints"] = interrupted["observed"]["checkpoints"] = count
            with self.assertRaisesRegex(coverage.CoverageError, "nonzero committed checkpoint count"):
                self.check()
        interrupted["expected"]["checkpoints"] = interrupted["observed"]["checkpoints"] = 1
        interrupted["proof"] = "none"
        with self.assertRaisesRegex(coverage.CoverageError, "required durability proof"):
            self.check()

    def test_retry_refuses_partial_commit_and_retry_and_leader_refuse_unresolved(self):
        success = next(row for row in self.ledger["records"] if row["expected"]["outcome"] == "committed")
        outcome = {**success["expected"], "outcome": "interrupted", "error_code": "Interrupted",
                   "checkpoints": 1}
        evidence = {**success, "identity": "original-interrupted-command",
                    "expected": outcome, "observed": dict(outcome)}
        self.ledger["records"].append(evidence)
        def check_ledger(scenario):
            coverage.check_ledger(self.ledger, self.entry, scenario, self.config, self.revision,
                                  self.context["case"], coverage.Artifacts(self.root))
        with self.assertRaisesRegex(coverage.CoverageError, "retry scenario"):
            check_ledger("retry")
        outcome = {**success["expected"], "outcome": "unresolved"}
        evidence.update(expected=outcome, observed=dict(outcome), proof="none")
        for scenario in ("retry", "leader"):
            with self.subTest(scenario=scenario), self.assertRaisesRegex(
                    coverage.CoverageError, "settle the operation"):
                check_ledger(scenario)

    def test_docker_run_needs_its_docker_journal(self):
        with self.assertRaisesRegex(coverage.CoverageError, "needs its Docker event journal"):
            self.check(journal=False)

    def test_journal_must_record_each_physical_fault(self):
        self.journal = [line for line in self.journal if json.loads(line)["Action"] != "kill"]
        with self.assertRaisesRegex(coverage.CoverageError, "lacks leader-killed"):
            self.check()

    def test_storage_bridge_detach_cannot_prove_a_raft_partition(self):
        self.journal = [line.replace('"cprim-synthetic"', '"cprim-synthetic-objects"')
                        if json.loads(line)["Type"] == "network" else line for line in self.journal]
        with self.assertRaisesRegex(coverage.CoverageError, "lacks quorum-refused"):
            self.check()

    def test_journal_must_keep_the_observed_fault_order(self):
        # Docker started the voter before it was killed, so the observed
        # restart after the kill never happened.
        restart = self.journal.pop(next(index for index, line in enumerate(self.journal) if index > 0
                                        and json.loads(line)["Action"] == "start"))
        self.journal.insert(1, restart)
        with self.assertRaisesRegex(coverage.CoverageError, "Docker journal lacks"):
            self.check()

    def test_a_retained_voter_restart_cannot_substitute_for_standby_start(self):
        standby = self.observations["processes"][3]["id"]
        leader = self.observations["processes"][0]["id"]
        index = next(i for i, line in enumerate(self.journal) if json.loads(line)["Actor"]["ID"] == standby)
        self.journal[index] = self.event("container", "start", leader, **{coverage.SLOT_ROLE_LABEL: "standby"})
        with self.assertRaisesRegex(coverage.CoverageError, "voter-replaced standby start"):
            self.check()
        self.journal[index] = self.event("container", "start", standby, **{coverage.SLOT_ROLE_LABEL: "voter"})
        with self.assertRaisesRegex(coverage.CoverageError, "voter-replaced standby start"):
            self.check()

    def test_replacement_cannot_claim_two_initial_voters(self):
        replacement = next(event for event in self.observations["events"] if event["kind"] == "voter-replaced")
        replacement["subjects"] = [process["id"] for process in self.observations["processes"][:2]]
        with self.assertRaisesRegex(coverage.CoverageError, "one initial voter and one standby"):
            self.check()

    def test_development_run_is_never_evidence(self):
        self.context["platform"] = self.observations["platform"] = "development"
        with self.assertRaisesRegex(coverage.CoverageError, "not primitive evidence"):
            self.check(journal=False)
        self.assertEqual(self.check(journal=False, development=True)["platform"], "development")
        with self.assertRaisesRegex(coverage.CoverageError, "only a Docker run has one"):
            self.check(development=True)

    def test_observed_platform_must_be_the_runners(self):
        self.context["platform"] = "development"
        with self.assertRaisesRegex(coverage.CoverageError, "another platform"):
            self.check(journal=False, development=True)
        self.context["platform"], self.observations["platform"] = "docker", "development"
        with self.assertRaisesRegex(coverage.CoverageError, "Only constrained Docker observations"):
            self.check()

    def test_rustfs_outage_needs_the_rustfs_containers_events(self):
        rustfs = "7" * 64
        observation = {"processes": self.observations["processes"],
                       "events": [{"sequence": 1, "kind": "rustfs-unavailable", "subjects": ["rustfs"]},
                                  {"sequence": 2, "kind": "rustfs-returned", "subjects": ["rustfs"]}]}
        role = {coverage.ROLE_LABEL: "rustfs"}
        outage = [self.event("container", "die", rustfs, exitCode="0", **role),
                  self.event("container", "start", rustfs, **role)]
        coverage.check_journal(coverage.read_journal("\n".join(outage).encode()), observation)
        voter = self.observations["processes"][0]["id"]
        wrong = [self.event("container", "die", voter, exitCode="0"), self.event("container", "start", voter)]
        with self.assertRaisesRegex(coverage.CoverageError, "lacks rustfs-unavailable"):
            coverage.check_journal(coverage.read_journal("\n".join(wrong).encode()), observation)

    def test_omitted_operation_refuses(self):
        self.ledger["records"].pop()
        with self.assertRaisesRegex(coverage.CoverageError, "omits or substitutes"):
            self.check()

    def test_marker_must_bind_the_written_artifacts(self):
        marker = {"cell": self.cell, "source_revision": self.revision, "configuration": self.config,
                  "observations_sha256": "0" * 64, "ledger_sha256": "0" * 64}
        with self.assertRaisesRegex(coverage.CoverageError, "lacks matching"):
            self.check(marker)

    def test_mislabeled_context_refuses(self):
        self.context["scenario"] = "retry"
        with self.assertRaisesRegex(coverage.CoverageError, "mislabels"):
            self.check()

    def test_observed_processes_must_be_the_runners(self):
        self.observations["processes"] = copy.deepcopy(self.observations["processes"])
        self.observations["processes"][0]["cgroup"] = "elsewhere"
        with self.assertRaisesRegex(coverage.CoverageError, "differ from the runner"):
            self.check()


if __name__ == "__main__":
    unittest.main()
