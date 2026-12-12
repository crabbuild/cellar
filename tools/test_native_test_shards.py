# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Exercise the native shard plan's refusals, test shares and commands."""
import contextlib
import io
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).parent))
import native_test_shards as shards  # noqa: E402


def package(name, *targets, member=True):
    return {"id": name, "name": name, "member": member,
            "targets": [{"kind": [kind], "name": target, "test": test} for kind, target, test in targets]}


PACKAGES = [
    package("app", ("lib", "app", True), ("bin", "tool", True), ("bin", "untested", False),
            ("test", "fast", True), ("test", "pair", True), ("test", "slow", True),
            ("custom-build", "build-script-build", False)),
    package("recovery", ("test", "pair", True)),
    package("cellar-python", ("test", "python", True)),
    package("dependency", ("lib", "dependency", True), member=False),
]
METADATA = {"packages": PACKAGES, "workspace_members": [p["id"] for p in PACKAGES if p["member"]]}
VALID = ("--lib --bin=tool --test=fast", "--test=pair")


def plan(*assigned, split=("slow",), shared=frozenset({"--test=pair"})):
    return shards.plan(METADATA, assigned, split, shared)


class Plan(unittest.TestCase):
    def test_every_campaign_target_runs_in_exactly_one_shard(self):
        self.assertEqual(plan(*VALID), [["--lib", "--bin=tool", "--test=fast"], ["--test=pair"]])

    def test_refuses_unassigned_repeated_foreign_or_ambiguous_targets(self):
        for name, assigned, kwargs, message in (
                ("unassigned target", ("--lib --bin=tool", "--test=pair"), {}, "Assign these.*app test fast"),
                ("target in two shards", VALID + ("--test=fast",), {}, "more than one shard: app test fast"),
                ("split target also assigned", VALID + ("--test=slow",), {}, "more than one shard: app test slow"),
                ("untested target", VALID + ("--bin=untested",), {}, "does not test: app bin untested"),
                ("excluded package", VALID + ("--test=python",), {}, "--test=python selects no target"),
                ("unknown target", VALID + ("--test=missing",), {}, "--test=missing selects no target"),
                ("malformed selector", VALID + ("--tests",), {}, "Invalid target selector --tests"),
                ("empty shard", VALID + ("",), {}, "Every shard needs targets"),
                ("undeclared shared name", VALID, {"shared": frozenset()}, "without a SHARED entry: --test=pair"),
                ("stale shared name", VALID, {"shared": frozenset({"--test=pair", "--test=fast"})},
                 "must each pick targets in several packages: --test=fast")):
            with self.subTest(name), self.assertRaisesRegex(shards.ShardError, message):
                plan(*assigned, **kwargs)

    def test_shares_cover_each_listed_test_once(self):
        names = ["e", "a", "d", "b", "c"]
        self.assertEqual(shards.shares(names, 3), [["a", "d"], ["b", "e"], ["c"]])
        for listed in ([], ["a", "a"]):
            with self.subTest(listed), self.assertRaises(shards.ShardError):
                shards.shares(listed, 3)


class Run(unittest.TestCase):
    def test_daemon_shard_runs_with_its_built_operator_cli(self):
        commands = []

        def execute(argv, timings=None, capture=False, env=None):
            commands.append((argv, env))
            return 0, "a: test\n" if capture else None

        with tempfile.TemporaryDirectory() as scratch, \
                mock.patch.object(shards, "plan", return_value=[["--test=native_raft_daemon"]]), \
                mock.patch.object(shards, "execute", execute), contextlib.redirect_stdout(io.StringIO()):
            target = Path(scratch) / "target"
            cli = target / "debug" / ("cellar.exe" if os.name == "nt" else "cellar")
            cli.parent.mkdir(parents=True)
            cli.touch()
            failed = shards.run(1, {"target_directory": str(target)}, Path(scratch) / "durations.json")
        self.assertFalse(failed)
        self.assertEqual(commands[1][1]["CELLAR_RAFT_OPERATOR_CLI"], str(cli))
        self.assertTrue(all(env is None for _, env in commands[:1] + commands[2:]))

    def run_shard(self, number, listing):
        commands = []

        def execute(argv, timings=None, capture=False, env=None):
            commands.append(argv)
            return 0, listing if capture else None

        with tempfile.TemporaryDirectory() as scratch, mock.patch.object(shards, "SHARDS", VALID), \
                mock.patch.object(shards, "SPLIT", ("slow",)), \
                mock.patch.object(shards, "SHARED", frozenset({"--test=pair"})), \
                mock.patch.object(shards, "execute", execute), contextlib.redirect_stdout(io.StringIO()):
            failed = shards.run(number, METADATA, Path(scratch) / "durations.json")
        self.assertFalse(failed)
        return commands

    def test_shards_run_their_targets_then_a_share_of_the_split_binary_by_exact_name(self):
        campaign, serial = shards.CAMPAIGN, shards.SERIAL
        listing = [*campaign, "--test=slow", "--locked", "--", "--list", "--format", "terse"]
        self.assertEqual(self.run_shard(1, "c: test\nb: test\na: test\n"), [
            [*campaign, "--lib", "--bin=tool", "--test=fast", "--test=slow", "--locked", "--no-run"],
            [*campaign, "--lib", "--bin=tool", "--test=fast", *serial],
            shards.PERF,
            listing,
            [*campaign, "--test=slow", *serial, "--exact", "a", "c"]])
        # An empty share must not run the binary without filters.
        self.assertEqual(self.run_shard(2, "a: test\n"), [
            [*campaign, "--test=pair", "--test=slow", "--locked", "--no-run"],
            [*campaign, "--test=pair", *serial],
            listing])

    def test_campaign_command_is_the_unsharded_one_without_fail_fast(self):
        self.assertEqual(shards.CAMPAIGN + ["--lib", "--tests"] + shards.SERIAL, [
            "cargo", "test", "--workspace", "--exclude", "cellar-python", "--exclude", "cellar-javascript",
            "--exclude", "cellar-rpc-qualification", "--all-features", "--lib", "--tests", "--locked",
            "--no-fail-fast", "--", "--test-threads=1"])


class Durations(unittest.TestCase):
    def test_serial_output_yields_per_binary_and_per_test_seconds(self):
        timings = shards.Timings()
        for text, now in (
                ("     Running tests/a.rs (target/debug/deps/a-0123456789abcdef)\n\nrunning 2 tests\n", 0),
                ("test one ... ", 1), ("[debug] fixture output\nok\n", 3), ("test two", 4), (" ... ", 4.5),
                ("ok\n\ntest result: ok. 2 passed\n", 9),
                ("     Running tests/harness.rs (target/debug/deps/harness-fedcba9876543210)\n", 10)):
            timings.observe(text, now)
        timings.close(12)
        self.assertEqual(timings.report(), {
            "binaries": [{"binary": "a", "seconds": 9}, {"binary": "harness", "seconds": 2}],
            "tests": [{"binary": "a", "test": "one", "seconds": 3.5}, {"binary": "a", "test": "two", "seconds": 4.5}]})


if __name__ == "__main__":
    unittest.main()
