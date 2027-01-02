# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Failure controls for disposable workspace CI. No Docker or network required."""

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from tools.qualification.unkernel import repository as repo, workspace_ci as ci, workspace_image as image


INFO = dict(members=["crates/cellule", "tools/xtask"], rust_files=10)


def report(case):
    lines = ["Linux aarch64", f"rustc {repo.RUST} (hash)", f"cargo {repo.RUST} (hash)",
             "/opt/source.tar: OK", "Cargo.lock: OK"]
    if case == "cold":
        lines.extend(["Checked module layout for 10 Rust files", "b" * 64 + "  target/debug/cellule-xtask"])
        crates = ["anyhow", "proc-macro2", "quote", "syn", "unicode-ident", "cellule-xtask"]
        stderr = "".join(f"   Compiling {name} v1\n" for name in crates)
    elif case == "check":
        lines.extend(["17", *INFO["members"]])
        stderr = "  Checking cellule-xtask v0.1.0\n"
    else:
        package, _, binaries = ci.SUITES[case]
        lines.append(f"cargo-nextest {repo.NEXTEST} (hash)")
        tests = (["cellule-ltx::committed_image bounded_image_digest_matches_sqlite_across_wal_lifecycles",
                  "cellule-ltx::extent_tree tree", "cellule-ltx::file_lock locks"]
                 if case == "ltx" else ["cellule-container tests::operation_names_are_unique_and_round_trip"])
        lines.extend("expected " + test for test in tests)
        lines.extend("a" * 64 + f"  target/debug/deps/{target}-123" for target in binaries)
        stderr = f"  Compiling {package} v0.5.0\n"
        stderr += "".join(f"  PASS [ 0.1s] {name}\n" for name in tests)
        stderr += f" Summary [ 1s] {len(tests)} tests run: {len(tests)} passed, 0 skipped\n"
    lines.append(f"retired {case}")
    return dict(invocation_us=5000, records=[dict(id=1, exit_code=0, stdout="\n".join(lines), stderr=stderr)])


class Workspace(unittest.TestCase):
    def test_required_build_and_test_evidence(self):
        for case in ("cold", "check", "ltx", "container"):
            with self.subTest(case=case):
                data = report(case)
                self.assertEqual(ci.validate(data, case, INFO)["case"], case)
                row, = data["records"]
                row["stdout"] = row["stdout"].replace("retired", "wrong owner")
                with self.assertRaises(ValueError):
                    ci.validate(data, case, INFO)

    def test_rejects_partial_builds_stale_outputs_and_skips(self):
        for case, old, new in (
                ("cold", "Compiling syn", "Fresh syn"), ("cold", "10 Rust files", "0 Rust files"),
                ("check", "17", "0"), ("check", "tools/xtask", "tools/other"),
                ("check", "Checking", "Fresh"), ("ltx", "file_lock-123", "other-123"),
                ("ltx", "expected ", "missing "), ("ltx", "0 skipped", "1 skipped"), ("container", "Compiling", "Fresh"),
                ("container", "cellule_container-123", "cellule_container-123.d")):
            with self.subTest(case=case, old=old):
                data = report(case)
                row, = data["records"]
                for field in ("stdout", "stderr"):
                    row[field] = row[field].replace(old, new)
                with self.assertRaises(ValueError):
                    ci.validate(data, case, INFO)

    @patch.object(repo, "launch")
    def test_private_workspaces_join_and_cleanup_even_on_failure(self, launch):
        roots = []

        def run(binary, kernel, disk, info, output, root, case, script, *, workspace):
            self.assertEqual(workspace, case == "container")
            self.assertEqual("-fuse-ld=lld -Wl,--threads=1,-O0" in script, workspace)
            self.assertEqual("ip link set lo up" in script, workspace)
            self.assertTrue((root / "cache").is_dir())
            self.assertIn("--offline", script)
            roots.append(root)
            data = report(case)
            if case == "container":
                data["records"][0]["exit_code"] = 101
            return data, 6000

        launch.side_effect = run
        with self.assertRaisesRegex(ValueError, "101"):
            ci.wave("host", "kernel", "disk", INFO, "out", ("ltx", "container"))
        self.assertEqual(len(set(roots)), 2)
        self.assertFalse(any(root.exists() for root in roots))

    @patch.object(repo, "launch", side_effect=lambda *args, **kw: (report(args[-2]), 6000))
    def test_sequential_invocations_cannot_qualify(self, launch):
        with patch.object(ci.time, "monotonic_ns", side_effect=[0, 10_000_000]):
            with self.assertRaisesRegex(ValueError, "overlap"):
                ci.wave("host", "kernel", "disk", INFO, "out", ("cold", "check"))
        with patch.object(ci.time, "monotonic_ns", side_effect=[0, 7_000_000]):
            wave = ci.wave("host", "kernel", "disk", INFO, "out", ("cold", "check"))
            self.assertEqual(wave["overlap_us"], 3000)

    @patch.object(image, "snapshot", return_value=(INFO, b"source"))
    @patch.object(ci, "wave")
    def test_reject_stale_cache_and_do_not_publish_partial_results(self, wave, _snapshot):
        with tempfile.TemporaryDirectory() as tmp:
            bundle = Path(tmp)
            path = bundle / "inputs.json"
            path.write_text(json.dumps(dict(INFO, rust_files=1)))
            with self.assertRaisesRegex(ValueError, "checkout"):
                ci.run("host", "kernel", bundle, bundle)
            wave.assert_not_called()
            path.write_text(json.dumps(INFO))
            wave.side_effect = [dict(overlap_us=1), RuntimeError("failed")]
            with self.assertRaisesRegex(RuntimeError, "failed"):
                ci.run("host", "kernel", bundle, bundle)
            self.assertFalse((bundle / "summary.json").exists())
