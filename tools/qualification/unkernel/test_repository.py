# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Offline controls for the disposable Rust build campaign."""

import io
import json
from pathlib import Path
import subprocess
import tarfile
import tempfile
import unittest
from unittest.mock import patch

from tools.qualification.unkernel import repository as repo


SUITES = [repo.TARGET]


def report(case):
    lines = ["Linux aarch64", f"rustc {repo.RUST} (hash)", f"cargo {repo.RUST} (hash)",
             "/opt/source.tar: OK", "/opt/Cargo.lock: OK"]
    stderr = ""
    filename = "libcellule_logic-abc.rmeta"
    if case == "test":
        lines.append(f"cargo-nextest {repo.NEXTEST} (hash)")
        filename = "startup_confirmation-123"
        stderr = "  PASS [ 0.01s] (1/5) cellule-logic history::example\n"
        stderr += "".join(f"  PASS [ 0.01s] ({i}/5) cellule-logic::startup_confirmation {name}\n"
                         for i, name in enumerate(sorted(repo.REQUIRED), 2))
        stderr += "  Summary [ 0.04s] 5 tests run: 5 passed, 0 skipped\n"
    lines.append("b" * 64 + "  target/debug/deps/" + filename)
    return dict(invocation_us=42, records=[dict(id=1, exit_code=0, stdout="\n".join(lines) + "\n",
                                                stderr=stderr)])


class Repository(unittest.TestCase):
    def test_snapshot_contains_only_committed_package(self):
        info, archive, lock = repo.snapshot()
        self.assertEqual(info["source_sha256"], repo.sha256(archive))
        self.assertEqual(lock.count(b"[[package]]"), 1)
        with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
            paths = [entry.name for entry in tar if entry.isfile()]
            self.assertTrue(all(path.startswith(repo.CRATE + "/") for path in paths))
            for filename in ("Cargo.toml", "lib.rs", "tests/startup_confirmation.rs"):
                name = repo.CRATE + "/" + filename
                self.assertEqual(tar.extractfile(name).read(), repo.git("show", info["commit"] + ":" + name))

    def test_projection_rejects_missing_duplicate_or_new_dependencies(self):
        entry = b'[[package]]\nname = "cellule-logic"\nversion = "0.5.0"\n'
        for data in (b"", entry * 2, entry + b'dependencies = ["new"]\n'):
            with self.assertRaises(ValueError):
                repo.package_lock(data)

    def test_unverified_nextest_never_extracted(self):
        with patch.object(repo, "urlopen", return_value=io.BytesIO(b"wrong")):
            with self.assertRaisesRegex(ValueError, "digest"):
                repo.nextest()

    def test_missing_proof_or_failed_guest(self):
        for change in (dict(id=2), dict(exit_code=False), dict(exit_code=101),
                       dict(stdout="Linux aarch64"), dict(id=True)):
            data = report("check")
            data["records"][0].update(change)
            with self.assertRaises(ValueError):
                repo.validate(data, "check", SUITES)
        with self.assertRaises(ValueError):
            repo.validate(report("check"), "test", SUITES)
        with self.assertRaises(ValueError):
            repo.validate(report("test"), "check", SUITES)

    def test_guest_identity_and_artifact(self):
        for old in ("Linux aarch64", "rustc", "cargo-nextest", "/opt/Cargo.lock: OK", "b" * 64):
            data = report("test")
            record = data["records"][0]
            record["stdout"] = record["stdout"].replace(old, "changed")
            with self.assertRaises(ValueError):
                repo.validate(data, "test", SUITES)

    def test_slow_tests_still_count_toward_the_total(self):
        data = report("test")
        row = data["records"][0]
        row["stderr"] = row["stderr"].replace("5 passed,", "5 passed (1 slow),")
        self.assertEqual(len(repo.validate(data, "test", SUITES)["passed"]), 5)

    def test_all_test_binaries_are_required(self):
        with self.assertRaises(ValueError):
            repo.validate(report("test"), "test", SUITES + ["another_suite"])

    def test_missing_duplicate_and_skipped_results(self):
        for old, new in (("0 skipped", "1 skipped"), ("5 passed", "4 passed"),
                         ("PASS", "FAIL"), (min(repo.REQUIRED), max(repo.REQUIRED)),
                         (min(repo.REQUIRED), "other")):
            data = report("test")
            record = data["records"][0]
            record["stderr"] = record["stderr"].replace(old, new)
            with self.assertRaises(ValueError):
                repo.validate(data, "test", SUITES)

    @patch("builtins.print")
    def test_fresh_guests_share_only_inputs_and_kernel_cache(self, _print):
        for fail in (False, True):
            with tempfile.TemporaryDirectory() as tmp, patch.object(subprocess, "check_output") as launch:
                out = Path(tmp)
                info = dict(suites=SUITES, rootfs_sha256="a" * 64, source_sha256="b" * 64, lock_sha256="c" * 64)
                test = report("test")
                test["records"][0]["exit_code"] = int(fail)
                launch.side_effect = [json.dumps(report("check")), json.dumps(test)]
                if fail:
                    with self.assertRaises(ValueError):
                        repo.exercise("binary", "kernel", "disk", info, out)
                    self.assertFalse((out / "summary.json").exists())
                else:
                    repo.exercise("binary", "kernel", "disk", info, out)
                    summary = json.loads((out / "summary.json").read_text())
                    self.assertEqual(len(summary["results"][1]["passed"]), 5)
                first, second = launch.call_args_list
                self.assertNotEqual(first.args[0][3], second.args[0][3])
                self.assertEqual(first.kwargs["env"], second.kwargs["env"])
                for call in (first, second):
                    self.assertEqual(call.args[0][:3], ["binary", "oci", "build"])
                    self.assertIn("--locked --offline", call.args[0][9])
                    self.assertEqual(set(call.kwargs["env"]), {"PATH", "CELLULE_UNKERNEL_CACHE"})
