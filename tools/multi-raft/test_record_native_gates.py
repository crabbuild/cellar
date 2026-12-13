# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""The local recorder must not manufacture completion from absent or mixed runs."""

from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import record_native_gates as gates


class NativeRecords(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.manifest, cls.baseline, cls.profiles, _ = gates.plan.load()
        cls.tasks = gates.selection(cls.manifest, ["CG-01"])

    def test_native_scope_in_dependency_order(self):
        tasks = gates.selection(self.manifest, None)
        self.assertEqual(tasks, gates.selection(self.manifest, []))
        self.assertEqual(sum(len(task["test_cases"]) for task in tasks), 147)
        prior = set()
        for task in tasks:
            self.assertLessEqual(set(task["depends_on"]), prior)
            prior.add(task["id"])
        self.assertEqual(prior, gates.NATIVE)
        for excluded in ("CG-13", "CG-15", "CG-16", "CG-17"):
            with self.assertRaises(gates.plan.PlanError):
                gates.selection(self.manifest, [excluded])

    def test_exact_target_from_relative_or_shared_output(self):
        for directory in ("target/debug/deps", "/tmp/path with spaces/target"):
            path = directory + "/native_cell_groups_contracts-abcdef0123456789"
            output = f"    Running tests/native_cell_groups_contracts.rs ({path})\n"
            target = "native_cell_groups_contracts"
            self.assertEqual(gates.test_binary(output, target), gates.ROOT / path)
            for bad in ("", output * 2, output.replace("contracts-", "other-")):
                with self.assertRaises(gates.plan.PlanError):
                    gates.test_binary(bad, target)

    def test_failed_command_retains_log_and_cannot_overwrite_it(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(gates, "ROOT", Path(tmp)):
            with patch.object(gates.subprocess, "run", return_value=subprocess.CompletedProcess([], 1)):
                with self.assertRaisesRegex(gates.plan.PlanError, "exited 1"):
                    gates.execute(["cargo", "check"], Path(tmp), 0)
                with self.assertRaises(FileExistsError):
                    gates.execute(["cargo", "check"], Path(tmp), 0)

    def test_fixture_progress_cannot_split_or_substitute_the_libtest_verdict(self):
        script = """
import sys
print("Running tests/storage.rs (target/storage-abc)", file=sys.stderr, flush=True)
print("test cuts ... ", end="", flush=True)
print("manifest crash boundary extents=true cut=image-write: PASS", file=sys.stderr, flush=True)
print(sys.argv[1])
print("test result: ok. 1 passed; 0 failed; 0 ignored;")
"""
        with tempfile.TemporaryDirectory() as tmp, patch.object(gates, "ROOT", Path(tmp)):
            for index, status in enumerate(("ok", "ignored", "FAILED")):
                run = gates.execute([sys.executable, "-c", script, status], Path(tmp), index)
                log = Path(tmp) / run["output"]
                self.assertEqual(gates.plan.digest(log), run["sha256"])
                output = log.read_text()
                self.assertIn("manifest crash boundary extents=true cut=image-write: PASS\n", output)
                self.assertEqual(gates.test_binary(output, "storage"), Path(tmp) / "target/storage-abc")
                if status == "ok":
                    gates.plan.check_exact_pass(output, "cuts")
                else:
                    with self.assertRaisesRegex(gates.plan.PlanError, "Case did not pass"):
                        gates.plan.check_exact_pass(output, "cuts")

    def test_managed_cases_use_only_the_verified_operator(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(gates, "ROOT", Path(tmp)), \
                patch.object(gates, "cargo_target_directory", return_value=Path(tmp) / "target"), \
                patch.dict(gates.os.environ, CELLAR_RAFT_OPERATOR_CLI="/unrelated"), \
                patch.object(gates.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)) as child:
            root = Path(tmp)
            cli = root / "target/debug/cellar"
            cli.parent.mkdir(parents=True)
            cli.write_bytes(b"operator")
            out = root / "record"
            out.mkdir()
            gates.execute(["cargo", "test", "--", "--list"], out, 0)
            self.assertNotIn("CELLAR_RAFT_OPERATOR_CLI", child.call_args.kwargs["env"])
            retained = gates.retain_operator(out, None)
            cli.write_bytes(b"changed after listing")
            gates.execute(["cargo", "test", "--", "case"], out, 1, retained)
            frozen = Path(child.call_args.kwargs["env"]["CELLAR_RAFT_OPERATOR_CLI"])
            self.assertEqual(frozen.read_bytes(), b"operator")
            with self.assertRaisesRegex(gates.plan.PlanError, "changed between targets"):
                gates.retain_operator(out, retained)
            frozen.write_bytes(b"changed archive")
            with self.assertRaisesRegex(gates.plan.PlanError, "Artifact hash mismatch"):
                gates.execute(["cargo", "test", "--", "case"], out, 2, retained)
            self.assertEqual(child.call_count, 2)

    def test_refuses_dirty_source_or_reused_directory(self):
        with patch.object(gates, "git", return_value=b" M Cargo.toml"):
            with self.assertRaisesRegex(gates.plan.PlanError, "clean checkout"):
                gates.clean_revision()
        with tempfile.TemporaryDirectory() as tmp, patch.object(gates, "ROOT", Path(tmp)), \
                patch.object(gates, "clean_revision", return_value="a" * 40):
            (Path(tmp) / ".cellar/cell-groups-evidence/existing").mkdir(parents=True)
            for name, error in (("existing", FileExistsError), ("../elsewhere", gates.plan.PlanError)):
                with self.assertRaises(error):
                    gates.run(self.tasks, self.manifest, self.baseline, self.profiles, "cellar-main", name)

    def test_replaced_binary_and_ignored_test_cannot_produce_records(self):
        task = self.tasks[0]
        host = "cellar-main"
        prefix = gates.plan.test_command(task, self.manifest["toolchain"], host)
        for mode in ("replaced", "ignored", "verified"):
            with self.subTest(mode), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp).resolve()
                binary = root / (task["test_target"] + "-123abc")
                binary.write_bytes(b"fixture")

                def execute(command, directory, index, operator=None):
                    output = directory / f"{index}.log"
                    log = "synthetic successful check"
                    if command[:len(prefix)] == prefix:
                        log = f"Running tests/test.rs ({binary})\n"
                        name = command[len(prefix)]
                        if name != "--list":
                            if mode == "replaced":
                                binary.write_bytes(b"replaced")
                            result = "ignored" if mode == "ignored" else "ok"
                            log += f"test {name} ... {result}\ntest result: ok. 1 passed; 0 failed; 0 ignored;\n"
                        else:
                            log += "".join(case["name"] + ": test\n" for case in task["test_cases"])
                    output.write_text(log)
                    return {"argv": command, "exit_code": 0, "output": str(output.relative_to(root)),
                            "sha256": gates.plan.digest(output)}

                revision = "a" * 40
                paths = {self.baseline["anchors"][key]["path"] for key in task["anchors"]}
                paths.add("crates/cellar/tests/" + task["test_target"] + ".rs")
                inputs = [{"path": path, "sha256": gates.plan.digest(binary)} for path in paths]

                def git_bytes(_, revision, path):
                    if path == gates.plan.HOST_MANIFEST:
                        return b'[package]\nname = "cellar-main"'
                    return b"fixture"

                with patch.object(gates, "ROOT", root), patch.object(gates, "execute", execute), \
                        patch.object(gates, "clean_revision", return_value=revision), \
                        patch.object(gates, "source_inputs", return_value=inputs), \
                        patch.object(gates.platform, "platform", return_value="synthetic"), \
                        patch.object(gates.plan, "git_bytes", git_bytes), \
                        patch.object(gates.subprocess, "check_output", side_effect=["fixture", b""]):
                    args = (self.tasks, self.manifest, self.baseline, self.profiles, host, "run")
                    record = root / ".cellar/cell-groups-evidence/run/CG-01-record.json"
                    if mode == "verified":
                        gates.run(*args)
                        verified = gates.plan.read_json(record)
                        self.assertEqual(verified["source_revision"], revision)
                        retained = root / verified["retained_test_binary"]
                        self.assertEqual(retained, record.parent / binary.name)
                        retained.write_bytes(b"corrupt after recording")
                        with self.assertRaisesRegex(gates.plan.PlanError, "Artifact hash mismatch"):
                            gates.plan.check_evidence(task, verified, self.manifest, self.baseline,
                                                      self.profiles, "", root)
                    else:
                        with self.assertRaisesRegex(gates.plan.PlanError, "executable changed|Case did not pass"):
                            gates.run(*args)
                        self.assertFalse(record.exists())
