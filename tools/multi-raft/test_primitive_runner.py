# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Runner planning, plan writing and development identities. No process starts here."""

import json
from pathlib import Path
import tempfile
import unittest

import primitive_coverage as coverage
import primitive_runner as runner


class PlanningTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.inventory = runner.load_inventory()

    def test_default_batching_matches_the_design(self):
        executions = runner.plan(self.inventory)
        cells = sum(len(execution["cells"]) for execution in executions)
        self.assertEqual(cells, sum(1 for _ in coverage.cells(self.inventory)))
        self.assertEqual(len(executions), 1736)
        self.assertEqual(max(len(execution["cells"]) for execution in executions), 5)

    def test_first_sql_slice_is_sixteen_executions_managed_first(self):
        executions = runner.plan(self.inventory, ["sql-binding"], ["retry"])
        self.assertEqual((len(executions), sum(len(execution["cells"]) for execution in executions)), (16, 48))
        namespaces = [execution["deployment"]["namespace"] for execution in executions]
        self.assertEqual(namespaces, ["managed"] * 8 + ["unmanaged"] * 8)
        for execution in executions:
            self.assertEqual(execution["case"], "primitives_sql_sessions_kv_ttl_and_revision_conditions")
            self.assertEqual([cell["configuration"]["path"] for cell in execution["cells"]],
                             ["sdk", "native", "axum"])
            self.assertEqual({cell["cell"].split("/")[0] for cell in execution["cells"]}, {"sql-binding"})
            for cell in execution["cells"]:
                shared = {axis: cell["configuration"][axis] for axis in runner.SHARED}
                self.assertEqual(shared, execution["deployment"])
                self.assertEqual(cell["faults"], ["commit-reply-lost", "same-id-reconciled"])

    def test_execution_names_are_unique_and_fit_the_identity_pattern(self):
        executions = runner.plan(self.inventory)
        names = [execution["name"] for execution in executions]
        self.assertEqual(len(names), len(set(names)))
        for name in names:
            self.assertTrue(coverage.matches(f"{name}-99", coverage.ID) and len(f"{name}-99") <= 64, name)

    def test_a_rerun_gets_a_new_execution_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory)
            first = runner.execution_id(report, "sql-binding-retry-mmq1")
            (report / "executions" / first).mkdir(parents=True)
            self.assertEqual((first, runner.execution_id(report, "sql-binding-retry-mmq1")),
                             ("sql-binding-retry-mmq1-1", "sql-binding-retry-mmq1-2"))


class PlanWriterTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.report = Path(self.temp.name) / "report"
        self.report.mkdir()
        inventory = runner.load_inventory()
        self.planned = runner.plan(inventory, ["sql-binding"], ["retry"])[0]
        self.binaries = {role: coverage.sha(role.encode()) for role in runner.ROLES}
        self.binaries["application"] = self.binaries["voter"]
        self.processes = [runner.development_process("x-1", slot, 100 + slot, 7, f"/private/slot-{slot}",
                                                     self.binaries["voter"]) for slot in range(3)]
        self.slots = [{"slot": slot, "role": "voter", "process": process["id"], "endpoints": {}}
                      for slot, process in enumerate(self.processes)]

    def write(self, ident="sql-binding-retry-mmq1-1", **changes):
        arguments = {"platform": "development", "revision": "a" * 40, "binaries": self.binaries,
                     "processes": self.processes, "slots": self.slots,
                     "rustfs": {"container": None, "endpoint": "http://127.0.0.1:1", "bucket": "b", "prefix": "p"},
                     **changes}
        return runner.write_plan(self.report, ident, self.planned, **arguments)

    def test_development_processes_are_unconstrained_and_never_reused(self):
        process = self.processes[0]
        self.assertTrue(coverage.matches(process["id"], coverage.SHA))
        self.assertEqual((process["cgroup"], process["cpu_millis"], process["memory_bytes"]),
                         ("unconstrained:100", 1000, 3 * 1024 ** 3))
        restarted = runner.development_process("x-1", 0, 100, 8, "/private/slot-0", self.binaries["voter"])
        self.assertNotEqual(restarted["id"], process["id"])

    def test_plan_and_contexts_repeat_the_same_facts(self):
        location, contexts = self.write()
        plan = json.loads(location.read_text())
        self.assertEqual(plan["cells"], contexts)
        self.assertEqual(len(contexts), 3)
        expected = dict(coverage.cells(runner.load_inventory()))
        for path in contexts:
            context = json.loads((self.report / path).read_text())
            self.assertEqual(set(context), set(coverage.RUN_CONTEXT.split()))
            entry, scenario, case, config, faults = expected[context["cell"]]
            self.assertEqual((context["entry"], context["scenario"], context["case"], context["configuration"]),
                             (entry["id"], scenario, case, config))
            self.assertEqual(sorted(context["faults"]), sorted(faults))
            for key in ("platform", "source_revision", "binaries", "processes"):
                self.assertEqual(context[key], plan[key if key != "source_revision" else "source_revision"])
            artifacts = self.report / context["artifact_prefix"]
            self.assertTrue(artifacts.is_dir() and not any(artifacts.iterdir()))

    def test_an_existing_execution_directory_is_never_reused(self):
        self.write()
        with self.assertRaises(FileExistsError):
            self.write()

    def test_unlisted_voter_executable_and_bad_revision_refuse(self):
        stray = dict(self.processes[0], voter_sha256=coverage.sha(b"stray"))
        with self.assertRaisesRegex(runner.RunnerError, "unlisted voter"):
            self.write(processes=[stray, *self.processes[1:]])
        with self.assertRaisesRegex(runner.RunnerError, "source revision"):
            self.write(ident="sql-binding-retry-mmq1-2", revision="main")

    def test_written_development_run_checks_only_as_development(self):
        """A synthetic ledger in the writer's layout checks only with --development."""
        _, contexts = self.write()
        path = contexts[0]
        context = json.loads((self.report / path).read_text())
        entry = next(entry for entry in runner.load_inventory()["entries"] if entry["id"] == "sql-binding")
        header = {"format": 1, "source_revision": context["source_revision"], "case": context["case"],
                  "configuration": context["configuration"]}
        ids = [process["id"] for process in self.processes]
        observations = {**header, "platform": "development", "binaries": context["binaries"],
                        "processes": context["processes"],
                        "groups": [{"history": f"g{n}", "voters": ids, "cells": 1} for n in range(2)],
                        "events": [{"sequence": 1, "kind": "commit-reply-lost", "subjects": ["op"]},
                                   {"sequence": 2, "kind": "same-id-reconciled", "subjects": ["op"]}]}
        outcome = {"outcome": "observed", "result_sha256": "1" * 64, "state_sha256": "2" * 64, "error_code": None}
        records = []
        for number, symbol in enumerate(entry["symbols"]):
            row = dict(outcome)
            if symbol in entry["refusals"]:
                row.update(outcome="refused", error_code=entry["refusals"][symbol])
            elif number == 0:
                row["outcome"] = "committed"
            records.append({"symbol": symbol, "identity": f"op-{number}", "expected": row, "observed": row,
                            "proof": "quorum" if row["outcome"] == "committed" else "none",
                            "duplicate_commits": 0})
        ledger = {**header, "records": records, "payloads": []}
        artifacts = self.report / context["artifact_prefix"]
        observed, recorded = json.dumps(observations).encode(), json.dumps(ledger).encode()
        (artifacts / "observations.json").write_bytes(observed)
        (artifacts / "ledger.json").write_bytes(recorded)
        marker = {"cell": context["cell"], "source_revision": context["source_revision"],
                  "configuration": context["configuration"], "observations_sha256": coverage.sha(observed),
                  "ledger_sha256": coverage.sha(recorded)}
        output = self.report / "output.log"
        output.write_text(f"running 1 test\ncellar_primitive_evidence {json.dumps(marker)}\n")
        result = coverage.check_run(self.report, self.report / path, output, development=True)
        self.assertEqual((result["platform"], result["records"]), ("development", len(entry["symbols"])))
        with self.assertRaisesRegex(coverage.CoverageError, "not primitive evidence"):
            coverage.check_run(self.report, self.report / path, output)


class RedactionTests(unittest.TestCase):
    def test_secrets_never_reach_stored_output(self):
        text = "token=abcdef access=ab secret=abcdef12 tail"
        self.assertEqual(runner.redact(text, ["abcdef", "abcdef12", "", None]),
                         "token=[redacted] access=ab secret=[redacted] tail")


if __name__ == "__main__":
    unittest.main()
