# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Exercise the native shard plan's refusals, test shares, commands and reruns."""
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
    package("cellule-python", ("test", "python", True)),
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

    def test_quick_runs_every_campaign_target_that_is_not_listed_as_slow(self):
        slow = "--test=slow --test=pair"
        self.assertEqual(shards.quick(METADATA, slow), ["--lib", "--bin=tool", "--test=fast"])
        self.assertEqual(shards.quick(METADATA, slow, "unit"), ["--lib", "--bin=tool"])
        self.assertEqual(shards.quick(METADATA, slow, "integration"), ["--test=fast"])
        for slow in ("--test=missing", "--bin=untested", "--test=python"):
            with self.subTest(slow), self.assertRaisesRegex(shards.ShardError, f"no campaign target: {slow}"):
                shards.quick(METADATA, slow)

    def test_raft_names_every_shard_that_holds_a_live_raft_target(self):
        self.assertEqual(shards.raft(("--lib --test=raft_command", "--test=native_raft_host --test=web",
                                      "--test=native_node", "--test=native_cell_groups_host")), [2, 4])
        self.assertTrue(shards.raft(shards.SHARDS))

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
            cli = target / "debug" / ("cellule.exe" if os.name == "nt" else "cellule")
            cli.parent.mkdir(parents=True)
            cli.touch()
            failed = shards.run(1, {"target_directory": str(target)}, Path(scratch) / "durations.json")
        self.assertFalse(failed)
        [(argv, env)] = [(argv, env) for argv, env in commands if env]
        self.assertEqual(argv, shards.command(shards.CAMPAIGN, ["--test=native_raft_daemon"]))
        self.assertEqual(env["CELLULE_RAFT_OPERATOR_CLI"], str(cli))

    def run_shard(self, number, listing):
        commands = []

        def execute(argv, timings=None, capture=False, env=None):
            commands.append(argv)
            return 0, listing if capture else None

        with tempfile.TemporaryDirectory() as scratch, mock.patch.object(shards, "SHARDS", VALID), \
                mock.patch.object(shards, "SPLIT", ("slow",)), mock.patch.object(shards, "PERF_SHARD", 1), \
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
            listing,
            [*campaign, "--lib", "--bin=tool", "--test=fast", *serial],
            [*shards.PERF, *shards.PERF_TARGETS, *serial],
            [*campaign, "--test=slow", *serial, "--exact", "a", "c"]])
        # An empty share must not run the binary without filters.
        self.assertEqual(self.run_shard(2, "a: test\n"), [
            [*campaign, "--test=pair", "--test=slow", "--locked", "--no-run"],
            listing,
            [*campaign, "--test=pair", *serial]])

    def test_campaign_command_is_the_unsharded_one_without_fail_fast(self):
        self.assertEqual(shards.CAMPAIGN + ["--lib", "--tests"] + shards.SERIAL, [
            "cargo", "test", "--workspace", "--exclude", "cellule-python", "--exclude", "cellule-javascript",
            "--exclude", "cellule-rpc-qualification", "--all-features", "--lib", "--tests", "--locked",
            "--no-fail-fast", "--", "--test-threads=1"])


FAILURE = """
test a::one ... FAILED
test two ... ok
test three ... FAILED

failures:

---- a::one stdout ----
failures:
    printed::by_a_child_test_process

test result: FAILED. 0 passed; 1 failed

failures:
    a::one
    three

test result: FAILED. 1 passed; 2 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.10s

error: test failed, to rerun pass `-p app --test fast`
     Running tests/harness.rs (target/debug/deps/harness-0123456789abcdef)
Error: fixture refused to start
error: test failed, to rerun pass `-p app --test harness`

Caused by:
  process didn't exit successfully: `harness-0123456789abcdef --test-threads=1` (exit status: 1)
error: 2 targets failed:
    `-p app --test fast`
    `-p app --test harness`
"""


class Failures(unittest.TestCase):
    def settle(self, output, *reruns, rerun=True, ran=True):
        """Fail one command, give each rerun an exit code; return its commands, summary rows and verdict."""
        commands, codes = [], list(reruns)

        def execute(argv, timings=None, capture=False, env=None):
            commands.append(argv)
            self.assertEqual(env, {"KEPT": "1"})
            if len(commands) == 1:
                return 101, output
            if ran and "--exact" in argv:
                timings.observe(f"test {argv[-1]} ... ", 0)
                timings.close(1)
            return codes.pop(0), ""

        with tempfile.TemporaryDirectory() as scratch, mock.patch.object(shards, "execute", execute), \
                mock.patch.dict(os.environ, GITHUB_STEP_SUMMARY=str(Path(scratch) / "summary.md")), \
                contextlib.redirect_stdout(io.StringIO()):
            _, failed = shards.test([(["base"], ["--lib"], (), {"KEPT": "1"})], rerun)
            rows = (Path(scratch) / "summary.md").read_text().splitlines()[2:]
        self.assertFalse(codes, "every expected rerun ran")
        return commands[1:], [row.strip("| ").split(" | ") for row in rows], failed

    def test_names_each_failed_target_and_the_tests_it_listed(self):
        self.assertEqual(shards.failures(FAILURE), [("--test=fast", ["a::one", "three"]), ("--test=harness", [])])
        self.assertEqual(shards.failures("error: test failed, to rerun pass `-p app --lib`\n"), [("--lib", [])])

    def test_reruns_each_failed_test_by_itself_and_reports_every_one(self):
        serial = shards.SERIAL
        commands, rows, failed = self.settle(FAILURE, 0, 0, 0)
        self.assertEqual(commands, [["base", "--test=fast", *serial, "--exact", "a::one"],
                                    ["base", "--test=fast", *serial, "--exact", "three"],
                                    ["base", "--test=harness", *serial]])
        self.assertEqual(rows, [["`--test=fast`", "`a::one`", shards.PASSED], ["`--test=fast`", "`three`", shards.PASSED],
                                ["`--test=harness`", "`(whole target)`", shards.PASSED]])
        self.assertFalse(failed)

    def test_a_failure_stands_unless_its_test_ran_again_and_passed(self):
        again, passed, once = shards.FAILED_AGAIN, shards.PASSED, shards.FAILED
        many = "failures:\n" + "".join(f"    t{n}\n" for n in range(shards.RERUN_LIMIT + 1)) \
            + "\ntest result: FAILED\nerror: test failed, to rerun pass `--lib`\n"
        for name, output, reruns, options, outcomes in (
                ("failed twice", FAILURE, (0, 101, 0), {}, [passed, again, passed]),
                ("rerun matched no test", FAILURE, (0, 0, 0), {"ran": False}, [again, again, passed]),
                ("strict campaign", FAILURE, (), {"rerun": False}, [once] * 3),
                ("build failure", "error: could not compile `app`\n", (), {}, [once]),
                ("too many to be chance", many, (), {}, [once] * (shards.RERUN_LIMIT + 1))):
            with self.subTest(name):
                _, rows, failed = self.settle(output, *reruns, **options)
                self.assertEqual([row[2] for row in rows], outcomes)
                self.assertTrue(failed)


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
