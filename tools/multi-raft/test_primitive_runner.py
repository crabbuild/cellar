# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Runner planning, plan writing, platforms' identities, CLI provisioning and assembly.

No process or container starts here."""

import json
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

import primitive_coverage as coverage
import primitive_control as control
import primitive_docker as docker
import primitive_lab as lab
import primitive_runner as runner


class PlanningTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.inventory = runner.load_inventory()

    def test_default_batching_matches_the_design(self):
        executions = runner.plan(self.inventory)
        cells = sum(len(execution["cells"]) for execution in executions)
        self.assertEqual(cells, sum(1 for _ in coverage.cells(self.inventory)))
        self.assertEqual(len(executions), 2016)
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

    def test_queue_retry_opens_physical_controls_and_operator_access(self):
        executions = runner.plan(self.inventory, ["queue"], ["retry"])
        self.assertEqual(len(executions), 16)
        for execution in executions:
            deployment = runner.voter_deployment(execution)
            self.assertEqual(deployment["target"], "queue")
            self.assertTrue(deployment["physical_controls"])
            self.assertTrue(deployment["operator_credentials"])
            self.assertNotIn("clock_control", deployment)

    def test_identified_kv_retry_has_two_stateless_paths(self):
        executions = runner.plan(self.inventory, ["kv-stateless-identity"], ["retry"])
        self.assertEqual(len(executions), 16)
        for execution in executions:
            self.assertEqual(runner.voter_deployment(execution)["target"], "kv")
            self.assertEqual([cell["configuration"]["path"] for cell in execution["cells"]],
                             ["native", "axum"])

    def test_ordinary_kv_bindings_and_revision_operator_keep_their_entry_points(self):
        for entry, paths in (("kv-binding", ["sdk", "native", "axum"]),
                             ("kv-operator-revisions", ["admin"])):
            with self.subTest(entry=entry):
                executions = runner.plan(self.inventory, [entry], ["retry"])
                self.assertEqual(len(executions), 16)
                for execution in executions:
                    deployment = runner.voter_deployment(execution)
                    self.assertEqual(deployment["target"], "kv")
                    self.assertEqual(deployment.get("operator_credentials", False), entry == "kv-operator-revisions")
                    self.assertEqual([cell["configuration"]["path"] for cell in execution["cells"]], paths)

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


    def test_clock_case_plans_all_four_timer_families_and_their_public_paths(self):
        executions = runner.plan(runner.load_inventory(), scenarios=["clock"])
        self.assertEqual(len(executions), 64)
        self.assertEqual({e["entry"] for e in executions}, {"alarms-cron", "kv-binding", "queue", "workflow"})
        for execution in executions:
            self.assertEqual(execution["case"], "primitives_clock_discontinuities_and_timer_generations")
            self.assertEqual({c["configuration"]["path"] for c in execution["cells"]}, {"sdk", "native", "axum"})
            self.assertTrue(runner.voter_deployment(execution)["clock_control"])
            self.assertEqual(runner.voter_deployment(execution).get("operator_credentials", False),
                             execution["entry"] == "queue")
        retry, = runner.plan(runner.load_inventory(), entries=["sql-binding"], scenarios=["retry"])[:1]
        self.assertNotIn("clock_control", runner.voter_deployment(retry))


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
        self.processes = [lab.development_process("x-1", slot, 100 + slot, 7, f"/private/slot-{slot}",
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
        restarted = lab.development_process("x-1", 0, 100, 8, "/private/slot-0", self.binaries["voter"])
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

    def test_a_planned_process_cannot_fill_two_slots(self):
        duplicate = dict(self.slots[1], process=self.slots[0]["process"])
        with self.assertRaisesRegex(runner.RunnerError, "exactly one distinct slot"):
            self.write(slots=[self.slots[0], duplicate, self.slots[2]])
        self.assertFalse((self.report / "executions").exists())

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
        self.assertEqual(lab.redact(text, ["abcdef", "abcdef12", "", None]),
                         "token=[redacted] access=ab secret=[redacted] tail")


class OperatorTests(unittest.TestCase):
    """The CLI provisioning sequence, against a scripted CLI."""

    def setUp(self):
        self.calls, self.files, self.failures = [], {}, {}
        self.revision = 10

    def execute(self, argv, environment):
        self.calls.append((argv, environment))
        verb = " ".join(argv[2:4])
        if self.failures.get(verb, 0):
            self.failures[verb] -= 1
            return 1, "", "Fleet state is unavailable or unconfirmed"
        if argv[2] == "status":
            return 0, json.dumps({"catalog_id": "c" * 32, "observed_revision": self.revision}), ""
        self.revision += 1
        if argv[2:4] == ["first-group", "standby"]:
            return 0, json.dumps({"standby": "s" * 64}), ""
        if argv[2:4] == ["first-group", "apply"]:
            return 0, json.dumps({"archive": {"stage": "archive_initialized"}}), ""
        return 0, json.dumps({"admission": {}}), ""

    def put(self, name, data):
        self.files[name] = json.loads(data)
        return f"/cli/{name}"

    def provision(self, target="sql"):
        operator = lab.Operator(self.execute, self.put, "http://10.0.0.10:8091", "t" * 64)
        operator.provision(["a" * 32, "b" * 32, "e" * 32], lambda index, revision: f"/cli/capacity-{index}.json",
                           target)
        return [argv for argv, _ in self.calls]

    def test_capacity_then_first_groups_with_exact_identities(self):
        mutations = [argv[2:argv.index("--fleet")] for argv in self.provision() if argv[2] != "status"]
        qualify = [argv for argv in mutations if argv[:2] == ["nodes", "qualify"]]
        self.assertEqual([argv[2] for argv in qualify], ["a" * 32, "b" * 32, "e" * 32])
        self.assertEqual([argv[argv.index("--operation-id") + 1] for argv in mutations if argv[0] == "nodes"],
                         [lab.hex16(30 + n) for n in range(6)])
        self.assertEqual([argv[:3] for argv in mutations if argv[0] == "first-group"],
                         [["first-group", "standby", "02" * 16], ["first-group", "apply", "02" * 16],
                          ["first-group", "standby", "03" * 16], ["first-group", "apply", "03" * 16]])
        setup = self.files["first-group-40.json"]
        reservation = setup["reservation"]
        self.assertEqual((reservation["group_id"], reservation["incarnation_id"], reservation["standby"]),
                         ("05" * 16, "04" * 16, "s" * 64))
        self.assertEqual([voter["member_id"] for voter in reservation["voters"]], [1, 2, 3])
        self.assertEqual((setup["publication"]["expected_revision"], setup["archive"]["expected_revision"]),
                         (reservation["expected_revision"] + 1, reservation["expected_revision"] + 2))

    def test_queue_provisions_separate_source_and_dead_letter_groups(self):
        planned = {"entry": "queue", "scenario": "retry", "deployment": {"image": "extents", "minimum": "s3"}}
        deployment = runner.voter_deployment(planned)
        self.assertEqual(deployment["target"], "queue")
        self.provision(deployment["target"])
        self.assertEqual(len(self.files), 3)
        groups = []
        for tag in (40, 50, 60):
            reservation = self.files[f"first-group-{tag}.json"]["reservation"]
            groups.append(tuple(reservation[name] for name in ("namespace_id", "group_id", "incarnation_id")))
            self.assertEqual([voter["member_id"] for voter in reservation["voters"]], [1, 2, 3])
        self.assertEqual(groups, [tuple(part * 16 for part in identity)
                                  for identity in [("02", "05", "04"), ("15", "16", "17"), ("1a", "1b", "1c")]])

    def test_a_failed_call_is_replayed_exactly(self):
        self.failures["first-group apply"] = 2
        argvs = self.provision()
        applies = [argv for argv in argvs if argv[2:4] == ["first-group", "apply"]]
        self.assertEqual(len(applies), 4)
        self.assertEqual(applies[0], applies[1])
        self.assertEqual(applies[1], applies[2])

    def test_standby_capacity_admission_does_not_change_first_group_voters(self):
        operator = lab.Operator(self.execute, self.put, "http://10.0.0.10:8091", "t" * 64)
        initial = ["a" * 32, "b" * 32, "e" * 32]
        standby = "d" * 32
        capacity_revisions = []

        def capacity(index, revision):
            capacity_revisions.append((index, revision))
            return f"/cli/capacity-{index}.json"

        with self.assertRaisesRegex(lab.RunnerError, "exactly three distinct voters"):
            operator.provision([*initial, standby], capacity)
        self.assertEqual(self.calls, [])
        operator.provision(initial, capacity)
        operator.admit(3, standby, capacity)
        self.assertEqual(capacity_revisions[-1], (3, self.revision - 2))
        for setup in self.files.values():
            self.assertEqual([voter["node_id"] for voter in setup["reservation"]["voters"]], initial)
        commands = [argv[2:5] for argv, _ in self.calls if argv[2] != "status"]
        self.assertEqual(commands[-2:], [["nodes", "qualify", standby], ["nodes", "activate", standby]])

    def test_kv_execution_provisions_the_kv_namespace(self):
        planned = {"entry": "kv-binding", "scenario": "retry", "deployment": {"image": "extents", "minimum": "s3"}}
        deployment = runner.voter_deployment(planned)
        self.assertNotIn("target", planned["deployment"])
        target = deployment["target"]
        self.assertEqual(target, "kv")
        paths = dict.fromkeys(("token", "version_key", "ca", "certificate", "key"), "/private")
        config = lab.slot_configuration(0, "managed", deployment, paths, {}, "ingress", None, [])
        self.assertEqual(config["target"], "kv")
        self.provision(target)
        for tag, expected in ((40, ("02", "05", "04")), (50, ("0e", "0f", "10"))):
            reservation = self.files[f"first-group-{tag}.json"]["reservation"]
            self.assertEqual(
                tuple(reservation[field] for field in ("namespace_id", "group_id", "incarnation_id")),
                tuple(byte * 16 for byte in expected),
            )

    def test_the_token_reaches_the_cli_only_through_its_environment(self):
        self.provision()
        for argv, environment in self.calls:
            self.assertNotIn("t" * 64, " ".join(argv))
            self.assertEqual(environment, {"CELLAR_ADMIN_TOKEN": "t" * 64})
            self.assertTrue(argv[:2] == ["raft", "fleet"] and "--json" in argv and "--admin-url" in argv)


class FaultControlTests(unittest.TestCase):
    def test_three_voter_clock_run_starts_its_control_mailbox(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            guest = MagicMock()
            guest.run.return_value = "0"
            guest.pull.side_effect = [{}, {"output.log": b"observed", "stderr.log": b""}]
            fixture = SimpleNamespace(lab=guest, root="/lab", report="/report",
                                      voters=[{}, {}, {}], deployment={"clock_control": True})
            with patch.object(docker, "GuestMailbox") as mailbox, patch.object(docker, "serve_controls") as serve:
                mailbox.return_value.directory = "/lab/secrets/control"
                output, errors, code = docker.Docker.run_test(fixture, root, "clock", ["test"], 60)
                mailbox.assert_called_once_with(guest, "/lab/secrets/control")
                serve.assert_called_once_with(fixture, mailbox.return_value)
            self.assertIn(f"{docker.CONTROL_ENV}=/lab/secrets/control ", guest.run.call_args.args[0])
            self.assertEqual((output, errors, code), (b"observed", b"", 0))

    def test_control_accepts_only_the_next_sequence_and_integer_slot(self):
        request = {"sequence": 2, "action": "kill", "slot": 0, "process": "a" * 64}
        self.assertEqual(control.request_fields(json.dumps(request).encode(), 2), ("kill", 0, "a" * 64))
        for change in ({"sequence": 1}, {"slot": True}, {"unexpected": "x"}):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "Invalid or out-of-order"):
                control.request_fields(json.dumps({**request, **change}).encode(), 2)

    def test_only_a_clock_action_can_supply_a_bounded_offset(self):
        request = {"sequence": 1, "action": "clock-offset", "slot": 2, "process": "b" * 64}
        encoded = lambda value: json.dumps(value).encode()
        self.assertEqual(control.request_fields(encoded({**request, "offset_ms": -2501}), 1),
                         ("clock-offset", 2, "b" * 64, -2501))
        with self.assertRaisesRegex(ValueError, "Invalid or out-of-order"):
            control.request_fields(encoded(request), 1)
        with self.assertRaisesRegex(ValueError, "Invalid or out-of-order"):
            control.request_fields(encoded({**request, "action": "pause", "offset_ms": 0}), 1)
        for offset in (True, None, "1", 1.5, -86_400_001, 86_400_001):
            with self.subTest(offset=offset), self.assertRaisesRegex(ValueError, "within one day"):
                control.request_fields(encoded({**request, "offset_ms": offset}), 1)

    def test_guest_mailbox_consumes_an_atomic_request_and_refuses_symlinks(self):
        class Lab:
            def run(self, script, data=None, timeout=10):
                return subprocess.run(["sh", "-c", script], input=data, capture_output=True,
                                      check=True, timeout=timeout).stdout.decode()

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            mailbox = docker.GuestMailbox(Lab(), str(root / "control"))
            self.assertIsNone(mailbox.take())
            source = root / "control" / "request.tmp"
            request = source.with_name("request.json")
            source.write_text('{"sequence":1}')
            source.replace(request)
            self.assertEqual(mailbox.take(), b'{"sequence":1}')
            self.assertIsNone(mailbox.take())
            mailbox.answer(b'{"sequence":1,"result":{}}')
            response = request.with_name("response.json")
            self.assertEqual(response.read_bytes(), b'{"sequence":1,"result":{}}')
            request.symlink_to(response)
            with self.assertRaises(subprocess.CalledProcessError):
                mailbox.take()
            self.assertTrue(response.exists())


class DockerContractTests(unittest.TestCase):
    """Each voter container's constraints and its process record."""

    CONTAINER = "f" * 64
    LIMITS = {"cpu.max": "100000 100000", "memory.max": str(3 * 1024 ** 3), "memory.swap.max": "0",
              "memory.current": "1"}

    def test_guest_runs_cannot_reuse_a_retained_voter_directory(self):
        class Lab:
            def __init__(self, home):
                self.home = home

            def run(self, command):
                if command == 'printf %s "$HOME"':
                    return str(self.home)
                return subprocess.check_output(["sh", "-c", command], text=True)

        with tempfile.TemporaryDirectory() as directory:
            client = Lab(Path(directory))
            first = Path(docker.allocate_guest_run(client))
            disk = first / "kv-binding-retry-mes1-1" / "slot-0"
            disk.mkdir(parents=True)
            marker = disk / "identity"
            marker.write_text("retained")
            second = Path(docker.allocate_guest_run(client))
            self.assertNotEqual(first, second)
            self.assertEqual(first.parent, second.parent)
            self.assertEqual(second.stat().st_mode & 0o777, 0o700)
            self.assertEqual(list(second.iterdir()), [])
            self.assertEqual(marker.read_text(), "retained")

    def test_the_record_names_the_container_its_disk_and_its_cgroup(self):
        record = docker.docker_process(self.CONTAINER, "/guest/slot-0", f"/system.slice/docker-{self.CONTAINER}.scope",
                                       self.LIMITS, "v" * 64)
        self.assertEqual(record, {"id": self.CONTAINER, "disk": "/guest/slot-0",
                                  "cgroup": f"/system.slice/docker-{self.CONTAINER}.scope", "cpu_millis": 1000,
                                  "memory_bytes": 3 * 1024 ** 3, "voter_sha256": "v" * 64})

    def test_other_effective_limits_or_a_foreign_cgroup_refuse(self):
        cgroup = f"/system.slice/docker-{self.CONTAINER}.scope"
        for change in ({"cpu.max": "200000 100000"}, {"cpu.max": "max 100000"}, {"memory.swap.max": "max"},
                       {"memory.max": str(4 * 1024 ** 3)}):
            with self.subTest(change=change), self.assertRaisesRegex(lab.RunnerError, "limits differ"):
                docker.docker_process(self.CONTAINER, "/d", cgroup, {**self.LIMITS, **change}, "v" * 64)
        with self.assertRaisesRegex(lab.RunnerError, "cgroup"):
            docker.docker_process(self.CONTAINER, "/d", "/system.slice/docker-other.scope", self.LIMITS, "v" * 64)

    def test_reserved_standby_uses_the_initial_cgroup_layout(self):
        initial = [docker.docker_process(str(number) * 64, f"/d/{number}",
                                         f"/system.slice/docker-{str(number) * 64}.scope", self.LIMITS, "v" * 64)
                   for number in range(1, 4)]
        voter = {"container": self.CONTAINER, "disk": "/d/new"}
        reserved = docker.docker_standby(voter, initial)
        self.assertEqual(reserved, docker.docker_process(self.CONTAINER, voter["disk"],
                                                         f"/system.slice/docker-{self.CONTAINER}.scope",
                                                         self.LIMITS, "v" * 64))
        initial[1]["cgroup"] = initial[1]["cgroup"].replace("system.slice", "another.slice")
        with self.assertRaisesRegex(lab.RunnerError, "different cgroup layouts"):
            docker.docker_standby(voter, initial)

    def test_docker_capacity_counts_the_standby(self):
        class Lab:
            def docker(self, *_args):
                return f"linux 2 5 {12 * 1024 ** 3}"

        docker.require_lab_capacity(Lab(), 3)
        with self.assertRaisesRegex(lab.RunnerError, "6 CPUs and 14.5 GiB for 4 voters"):
            docker.require_lab_capacity(Lab(), 4)

    def test_control_checks_the_plan_container_and_network_before_acting(self):
        commands = []
        labels = {docker.LABEL: "owned", docker.ROLE: "voter", docker.SLOT: "0"}
        network = {docker.LABEL: "owned"}
        container = self.CONTAINER

        class Lab:
            def docker(self, *args, timeout):
                commands.append(args)
                if args[0] == "inspect":
                    return f"{container} running {json.dumps(labels)}"
                if args[:2] == ("network", "inspect"):
                    return json.dumps(network)
                if args[0] == "wait":
                    return "137"
                return ""

        with tempfile.TemporaryDirectory() as directory:
            platform = docker.Docker(Lab(), "unused", "/guest", Path(directory) / "private",
                                     "managed", {}, "owned")
            platform.network_name, platform.prefix = "isolated", "10.231.1"
            platform.voters = [{"slot": 0, "container": container, "plan": {"id": container}}]
            with self.assertRaisesRegex(ValueError, "planned slot and process"):
                platform.control_voter("kill", 0, "e" * 64)
            self.assertEqual(commands, [])
            labels[docker.LABEL] = "other"
            with self.assertRaisesRegex(lab.RunnerError, "not an owned voter"):
                platform.control_voter("kill", 0, container)
            self.assertEqual([args[0] for args in commands], ["inspect"])
            labels[docker.LABEL] = "owned"
            network[docker.LABEL] = "other"
            with self.assertRaisesRegex(lab.RunnerError, "another execution"):
                platform.control_voter("disconnect", 0, container)
            self.assertEqual(commands[-1][:2], ("network", "inspect"))
            network[docker.LABEL] = "owned"
            platform.control_voter("disconnect", 0, container)
            self.assertEqual(commands[-1], ("network", "disconnect", "isolated", container))
            platform.control_voter("connect", 0, container)
            self.assertEqual(commands[-1], ("network", "connect", "--ip", "10.231.1.10", "isolated", container))
            self.assertEqual(platform.control_voter("kill", 0, container), {"process": container, "exit_code": 137})
            self.assertEqual(commands[-2:], [("kill", "--signal", "KILL", container), ("wait", container)])

    def test_suspension_confirms_state_and_cleanup_thaws_a_lost_pause_reply(self):
        container = self.CONTAINER
        labels = {docker.LABEL: "owned", docker.ROLE: "voter", docker.SLOT: "0"}

        class Lab:
            def __init__(self):
                self.state = "running"
                self.lose_pause = False
                self.commands = []

            def docker(self, *args, timeout=15):
                action = args[0]
                self.commands.append(action)
                if action == "inspect":
                    if args[1] == "--type":
                        return f"{container} {self.state} {json.dumps(labels)}"
                    return "0" if args[-2] == "{{.State.ExitCode}}" else self.state
                if action == "pause":
                    self.state = "paused"
                    if self.lose_pause:
                        raise lab.RunnerError("pause response lost")
                elif action == "unpause":
                    self.state = "running"
                elif action == "stop":
                    if self.state == "paused":
                        raise lab.RunnerError("stop refused on suspended voter")
                    self.state = "exited"
                return ""

        with tempfile.TemporaryDirectory() as directory:
            owned_lab = Lab()
            platform = docker.Docker(owned_lab, "image", "/guest", Path(directory) / "private",
                                     "managed", {}, "owned")
            platform.voters = [{"slot": 0, "container": container, "plan": {"id": container}}]
            with self.assertRaisesRegex(lab.RunnerError, "not paused"):
                platform.control_voter("resume", 0, container)
            self.assertEqual(platform.control_voter("pause", 0, container), {"process": container})
            self.assertEqual(owned_lab.state, "paused")
            with self.assertRaisesRegex(lab.RunnerError, "not running"):
                platform.control_voter("pause", 0, container)
            self.assertEqual(platform.control_voter("resume", 0, container), {"process": container})
            self.assertEqual(owned_lab.state, "running")

            owned_lab.lose_pause = True
            with self.assertRaisesRegex(lab.RunnerError, "response lost"):
                platform.control_voter("pause", 0, container)
            self.assertEqual(platform.stop(), {0: 0})
            self.assertEqual(owned_lab.commands[-4:], ["inspect", "unpause", "stop", "inspect"])

    def test_clock_action_updates_only_the_selected_read_only_mount(self):
        commands = []
        container = self.CONTAINER
        labels = {docker.LABEL: "owned", docker.ROLE: "voter", docker.SLOT: "0"}

        class Lab:
            def docker(self, *args, environment=None, timeout=15):
                if args[0] == "inspect":
                    return f"{container} running {json.dumps(labels)}"
                commands.append((args, environment))
                return container

            def run(self, script, timeout):
                return subprocess.run(["sh", "-c", script], capture_output=True, check=True,
                                      timeout=timeout).stdout.decode()

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            clock = root / "selected"
            clock.mkdir()
            peer = root / "peer"
            peer.mkdir()
            for path in (clock, peer):
                (path / "offset-ms").write_text("0\n")
            platform = docker.Docker(Lab(), "image", "/guest", root / "private", "managed", {}, "owned")
            platform.prefix, platform.network_name, platform.bucket, platform.user = "10.231.7", "n", "b", "501:20"
            voter = {"slot": 0, "disk": "/guest/slot-0", "identity": {"label": "primitive-0"},
                     "plan": {"id": container}}
            platform.voters = [voter]
            platform.create(voter)
            with self.assertRaisesRegex(lab.RunnerError, "no planned clock"):
                platform.control_voter("clock-offset", 0, container, -2501)
            voter["clock_directory"] = str(clock)
            platform.create(voter)
            self.assertEqual(platform.control_voter("clock-offset", 0, container, -2501),
                             {"process": container, "offset_ms": -2501})
            self.assertEqual((clock / "offset-ms").read_text(), "-2501\n")
            self.assertEqual((peer / "offset-ms").read_text(), "0\n")
            self.assertEqual((clock / "offset-ms").stat().st_mode & 0o777, 0o444)
        (ordinary, ordinary_env), (clocked, clocked_env) = commands
        self.assertNotIn("LD_PRELOAD", ordinary_env)
        self.assertIn(f"type=bind,src={clock},dst={docker.CLOCK_DIRECTORY},readonly", clocked)
        self.assertEqual(clocked_env["LD_PRELOAD"], docker.CLOCK_SHIM)
        self.assertEqual(clocked_env["CELLAR_PRIMITIVE_CLOCK_FILE"], f"{docker.CLOCK_DIRECTORY}/offset-ms")
        self.assertNotIn(docker.CLOCK_SHIM, ordinary)

    def test_voter_containers_are_constrained_and_keep_secrets_out_of_arguments(self):
        commands = []

        class Lab:
            context = "colima-cellar-multi-raft-test"

            def docker(self, *args, environment=None, timeout=600):
                commands.append((args, environment))
                return "c" * 64

        with tempfile.TemporaryDirectory() as directory:
            platform = docker.Docker(Lab(), "sha256:" + "1" * 64, "/guest", Path(directory) / "p", "managed",
                                     {"image": "materialized", "minimum": "s3"}, "sql-binding-retry-mms1-1")
            platform.prefix, platform.network_name, platform.bucket, platform.user = "10.231.7", "n", "b", "501:20"
            platform.create({"slot": 1, "disk": "/guest/x/slot-1", "identity": {"label": "primitive-1"}})
        (args, environment), = commands
        options = list(args)

        def value(flag):
            return options[options.index(flag) + 1]

        self.assertEqual((value("--cpus"), value("--memory"), value("--memory-swap")),
                         ("1", str(3 * 1024 ** 3), str(3 * 1024 ** 3)))
        self.assertEqual((value("--restart"), value("--cap-drop"), value("--security-opt"), value("--user")),
                         ("no", "ALL", "no-new-privileges", "501:20"))
        self.assertIn("--read-only", options)
        self.assertTrue(value("--tmpfs").startswith("/tmp:"))
        self.assertEqual([options[n + 1] for n, flag in enumerate(options) if flag == "--mount"],
                         ["type=bind,src=/guest/x/slot-1,dst=/guest/x/slot-1"])
        self.assertIn("io.cellar.primitive.run=sql-binding-retry-mms1-1", options)
        for secret in platform.secret_values():
            self.assertNotIn(secret, " ".join(options))
        self.assertEqual(environment["AWS_SECRET_ACCESS_KEY"], platform.secrets["secret"])


class AssemblyTests(unittest.TestCase):
    def test_the_report_cites_one_passing_docker_run_per_cell(self):
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory)
            (report / "binaries/native").mkdir(parents=True)
            for role in ("voter", "cli", "test"):
                (report / "binaries/native" / role).write_bytes(role.encode())
            planned = runner.plan(runner.load_inventory(), ["sql-binding"], ["retry"])[0]
            contexts = []
            for index, cell in enumerate(planned["cells"]):
                prefix = f"executions/x-1/cells/{index}"
                (report / prefix / "artifacts").mkdir(parents=True)
                for name in ("observations.json", "ledger.json"):
                    (report / prefix / "artifacts" / name).write_text("{}")
                context = {"cell": cell["cell"], "case": planned["case"], "configuration": cell["configuration"],
                           "artifact_prefix": f"{prefix}/artifacts"}
                (report / prefix / "context.json").write_text(json.dumps(context))
                contexts.append(f"{prefix}/context.json")
            (report / "executions/x-1/output.log").write_text("ok\n")
            (report / "executions/x-1/journal.jsonl").write_text("observed Docker events\n")
            attempt = {"execution": "x-1", "cells": [cell["cell"] for cell in planned["cells"]], "passed": True,
                       "evidence": True, "source_revision": "a" * 40, "exit_code": 0,
                       "argv": ["binaries/native/test", planned["case"], "--exact", "--test-threads=1",
                                "--nocapture"], "checks": {path: {"passed": True} for path in contexts}}
            failed = {**attempt, "execution": "y-1", "cells": ["sql-binding/never-passed"], "passed": False,
                      "evidence": False}
            (report / "attempts.json").write_text(json.dumps([attempt, attempt, failed]))
            summary = runner.assemble(report)
            value = json.loads((report / "report.json").read_text())
        self.assertEqual(set(value), set("format status source_revision source_inputs_sha256 contracts binaries "
                                         "runs".split()))
        self.assertEqual((summary["status"], summary["cited_cells"]), ("failed", 3))
        self.assertEqual(sorted(run["cell"] for run in value["runs"]), sorted(attempt["cells"]))
        for run in value["runs"]:
            self.assertEqual(set(run), set("cell case configuration binaries command observations journal ledger".split()))
            self.assertEqual(run["journal"]["path"], "executions/x-1/journal.jsonl")
            self.assertEqual(set(run["binaries"]), set(runner.ROLES))
        self.assertEqual({binary["role"] for binary in value["binaries"]}, set(runner.ROLES))


if __name__ == "__main__":
    unittest.main()
