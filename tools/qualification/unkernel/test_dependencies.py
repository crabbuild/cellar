# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Offline controls for the registry projection and warm-dependency campaign."""

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from tools.qualification.unkernel import dependencies as deps, repository as repo


def report():
    lines = ["Linux aarch64", f"rustc {repo.RUST} (hash)", f"cargo {repo.RUST} (hash)",
             "/opt/source.tar: OK", "Cargo.lock: OK", f"cargo-nextest {repo.NEXTEST} (hash)"]
    lines.extend("a" * 64 + f"  target/debug/deps/{target}-123" for target in ("cellule_native", "cellule_egress"))
    stderr = """   Compiling cellule-egress v0.5.0 (/opt/src/crates/cellule-egress)
   Compiling cellule-native v0.5.0 (/opt/src/crates/cellule-native)
   PASS [ 0.1s] (1/2) cellule-egress control::tests::cancelled_waiter_does_not_cancel_entered_installation
   PASS [ 0.1s] (2/2) cellule-native clone::bytes_envelope::tests::malformed_envelopes_cannot_allocate_or_hide_unbounded_metadata
   Summary [ 0.2s] 2 tests run: 2 passed, 0 skipped
"""
    return dict(invocation_us=42, records=[dict(id=1, exit_code=0, stdout="\n".join(lines), stderr=stderr)])


class Dependencies(unittest.TestCase):
    def test_no_repository_implementation_or_credentials_in_warm_inputs(self):
        info, source, files = deps.snapshot()
        self.assertEqual(repo.sha256(source), info["source_sha256"])
        self.assertIn("cellule-native::web", info["suites"])
        for name in deps.PACKAGES:
            self.assertEqual(files[f"crates/{name}/lib.rs"], b"")
        for path, data in files.items():
            if data:
                self.assertIn(Path(path).name, ("Cargo.toml", "Cargo.lock"))

    def test_projection_rejects_resolution_changes_and_path_dependencies(self):
        original = repo.git("show", "HEAD:Cargo.lock")
        entries = original.split(b"[[package]]")[1:]
        chosen = [p for p in entries if p.splitlines()[1] in (
            b'name = "cellule-native"', b'name = "cellule-egress"', b'name = "hex"')]
        lock = b"".join(b"[[package]]" + p for p in chosen)
        self.assertTrue(deps.locked_registry(original, lock))
        for bad in (lock.replace(b'checksum = "', b'checksum = "0'),
                    lock.replace(b'version = "', b'version = "9'),
                    lock.replace(b'registry+', b'git+'),
                    lock.replace(b'cellule-egress', b'cellule-logic')):
            with self.assertRaises(ValueError):
                deps.locked_registry(original, bad)

    def test_version_metadata_precedes_exact_executable_digests(self):
        data = report()
        row = data["records"][0]
        metadata = f"release: {repo.NEXTEST}\ncommit-hash: abc\ncommit-date: date\nhost: aarch64-unknown-linux-gnu\n"
        row["stdout"] = row["stdout"].replace("a" * 64, metadata + "a" * 64, 1)
        self.assertEqual(len(deps.validate(data, deps.PACKAGES)["artifacts"]), 2)
        row["stdout"] += "extra output\n"
        with self.assertRaisesRegex(ValueError, "executable"):
            deps.validate(data, deps.PACKAGES)

    def test_compilation_and_test_evidence(self):
        self.assertEqual(len(deps.validate(report(), deps.PACKAGES)["passed"]), 2)
        for field, old, new in (("stdout", "cellule_native", "cellule_egress"),
                                ("stdout", "Cargo.lock: OK", "wrong"),
                                ("stderr", "Compiling cellule-egress", "Fresh cellule-egress"),
                                ("stderr", "Compiling cellule-native", "Compiling url v1\nCompiling cellule-native"),
                                ("stderr", "0 skipped", "1 skipped")):
            data = report()
            row = data["records"][0]
            row[field] = row[field].replace(old, new)
            with self.assertRaises(ValueError):
                deps.validate(data, deps.PACKAGES)
        with self.assertRaises(ValueError):
            deps.validate(report(), [*deps.PACKAGES, "cellule-native::web"])

    @patch.object(repo, "launch")
    def test_wrong_revision_never_boots_and_failure_never_publishes_summary(self, launch):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            info, _, _ = deps.snapshot()
            manifest = out / "inputs.json"
            manifest.write_text(json.dumps(dict(info, commit="wrong")))
            with self.assertRaisesRegex(ValueError, "checkout"):
                deps.run("host", "kernel", out, out)
            launch.assert_not_called()
            manifest.write_text(json.dumps(info))
            failed = report()
            failed["records"][0]["exit_code"] = 101
            launch.return_value = failed, 100
            with self.assertRaisesRegex(ValueError, "101"):
                deps.run("host", "kernel", out, out)
            self.assertFalse((out / "summary.json").exists())
