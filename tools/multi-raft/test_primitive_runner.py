# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Runner planning, plan writing, platforms' identities, CLI provisioning and assembly.

No process or container starts here."""

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import subprocess
import tempfile
import threading
import unittest
from unittest import mock

import primitive_coverage as coverage
import primitive_docker as docker
import primitive_lab as lab
import primitive_node_inventory as node_inventory
import primitive_runner as runner


class SourceManifestTests(unittest.TestCase):
    def test_manifest_hashes_archived_sources_and_follows_tracked_links(self):
        with tempfile.TemporaryDirectory() as directory:
            repository = Path(directory)
            subprocess.run(["git", "init", "-q"], cwd=repository, check=True)
            for name in ["Cargo.toml", "Cargo.lock", "crates/source", "vendor/source",
                         "examples/source", "tools/source", "packages/cellar-sdk/index.d.ts"]:
                path = repository / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(name.encode())
            (repository / "examples/link").symlink_to("../crates/source")
            (repository / ".gitignore").write_text("*.bundle.js\n")
            subprocess.run(["git", "add", "."], cwd=repository, check=True)
            subprocess.run(["git", "-c", "user.name=Cellar Test", "-c",
                            "user.email=cellar-test@example.invalid", "-c", "commit.gpgsign=false",
                            "commit", "-qm", "source"], cwd=repository, check=True)
            revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repository, text=True).strip()
            (repository / "crates/source").write_bytes(b"local change")
            (repository / "examples/generated.bundle.js").write_bytes(b"generated")

            manifest = runner.source_manifest(repository, revision)
            self.assertEqual(manifest["crates/source"], coverage.sha(b"crates/source"))
            self.assertEqual(manifest["examples/link"], manifest["crates/source"])
            self.assertEqual(manifest["packages/cellar-sdk/index.d.ts"],
                             coverage.sha(b"packages/cellar-sdk/index.d.ts"))
            self.assertNotIn("examples/generated.bundle.js", manifest)


class GuestStagingTests(unittest.TestCase):
    def test_staging_binds_committed_runtime_files_and_refuses_reuse(self):
        with tempfile.TemporaryDirectory() as directory:
            repository = Path(directory) / "source"
            repository.mkdir()
            report = Path(directory) / "report"
            subprocess.run(["git", "init", "-q"], cwd=repository, check=True)
            sources = {}
            for source in coverage.NODE_STORAGE_FILES.values():
                path = repository / source
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(source.encode())
                sources[source] = coverage.sha(source.encode())
            subprocess.run(["git", "add", "."], cwd=repository, check=True)
            commit = ["git", "-c", "user.name=Cellar Test", "-c", "user.email=cellar-test@example.invalid",
                      "-c", "commit.gpgsign=false", "commit", "-qm"]
            subprocess.run([*commit, "storage source"], cwd=repository, check=True)
            revision, _ = runner.source_revision(repository)
            (repository / coverage.NODE_STORAGE_FILES["app.mjs"]).write_bytes(b"local change")

            manifest = runner.stage_guest(report, repository)
            self.assertEqual((manifest["role"], manifest["feature"], manifest["source_revision"]),
                             ("application", "javascript", revision))
            archive = report / manifest["artifact"]["path"]
            self.assertEqual(coverage.sha(archive.read_bytes()), manifest["artifact"]["sha256"])
            coverage.verify_node_storage(archive.read_bytes(), sources)
            self.assertEqual(json.loads(archive.with_suffix(".json").read_text()), manifest)
            self.assertEqual(runner.stage_guest(report, repository), manifest)

            archive.write_bytes(b"tampered")
            with self.assertRaisesRegex(lab.RunnerError, "different guest artifact"):
                runner.stage_guest(report, repository)
            self.assertEqual(archive.read_bytes(), b"tampered")

            subprocess.run(["git", "add", "."], cwd=repository, check=True)
            subprocess.run([*commit, "new revision"], cwd=repository, check=True)
            with self.assertRaisesRegex(lab.RunnerError, "different guest manifest"):
                runner.stage_guest(report, repository)


class NodeStorageTests(unittest.TestCase):
    def test_source_image_selects_and_checks_its_node_runtime(self):
        sources = {path: coverage.sha(path.encode()) for path in coverage.NODE_STORAGE_FILES.values()}
        sources["tools/multi-raft/primitive_node_storage_test.sh"] = "d" * 64
        digests = {"voter": "a" * 64, "cli": "b" * 64, "test": "d" * 64}
        revision = "f" * 40
        executable = f"{docker.NODE_PREFIX}/bin/node"
        files = {f"{docker.NODE_APP}/{name}": {"sha256": sources[path], "executable": False}
                 for name, path in coverage.NODE_STORAGE_FILES.items()}
        files[executable] = {"sha256": "c" * 64, "executable": True}
        inventory = {"prefix": docker.NODE_PREFIX, "executable": executable,
                     "entry": f"{docker.NODE_APP}/app.mjs", "working_directory": docker.NODE_APP, "files": files}

        def image(*args):
            if args[0] == "info":
                return f"linux 2 8 {16 * 1024 ** 3}"
            if args[0] == "ps":
                return ""
            if args[0] == "image":
                return revision
            path = args[-1]
            if path.endswith(docker.MANIFEST):
                return "\n".join(f"{digest}  {name}" for name, digest in sources.items())
            if path.endswith("/node-inventory.json"):
                return json.dumps(inventory)
            if path == executable:
                return f"{'c' * 64}  {executable}"
            role = next(role for role, name in docker.NODE_BINARIES.items() if path.endswith("/" + name))
            return f"{digests[role]}  {path}"

        lab_image = mock.Mock()
        lab_image.docker.side_effect = image
        options = (lab_image, "sha256:" + "1" * 64, revision, sources)
        self.assertEqual(docker.preflight(*options, feature="javascript"), digests)
        files[f"{docker.NODE_APP}/app.mjs"]["sha256"] = "e" * 64
        with self.assertRaisesRegex(lab.RunnerError, "inventory differs from committed source"):
            docker.preflight(*options, feature="javascript")

    def test_capture_binds_source_files_and_the_node_executable(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            node = root / "bin/node"
            node.parent.mkdir()
            node.write_bytes(b"fake Node for inventory capture only")
            metadata = {"platform": "linux", "version": "24.13.1", "arch": "arm64"}
            with mock.patch.object(node_inventory.subprocess, "check_output", return_value=json.dumps(metadata)):
                inventory = node_inventory.capture(root)
            self.assertEqual(inventory["target"], "aarch64-unknown-linux-gnu")
            self.assertEqual(inventory["entry"], str(root / "app/app.mjs"))
            self.assertEqual(inventory["files"][str(node)]["sha256"], coverage.sha(node.read_bytes()))
            for name, source in coverage.NODE_STORAGE_FILES.items():
                path = root / "app" / name
                self.assertEqual(path.read_bytes(), (coverage.ROOT / source).read_bytes())
                self.assertEqual(inventory["files"][str(path)]["sha256"], coverage.sha(path.read_bytes()))

    def test_provisioner_and_voter_mount_the_same_readonly_package(self):
        with tempfile.TemporaryDirectory() as directory:
            instance = mock.Mock()
            instance.docker.side_effect = lambda action, *_args, **_kwargs: "exited 0" if action == "inspect" else "a" * 64
            package = {name: b"verified" for name in coverage.NODE_STORAGE_FILES}
            docker_platform = docker.Docker(instance, "sha256:" + "1" * 64, "/guest", Path(directory) / "private",
                                            "unmanaged", {"feature": "javascript"}, "node-1", package_files=package)
            docker_platform.prefix, docker_platform.storage_prefix = "10.231.7", "10.231.8"
            docker_platform.network_name, docker_platform.storage_network = "peer", "objects"
            docker_platform.user, docker_platform.bucket = "1000:1000", "isolated"
            slot = {"slot": 0, "disk": "/guest/node-1/slot-0", "identity": {"label": "primitive-0"}}
            docker_platform.voters = [slot]
            docker_platform.provision()
            docker_platform.create(slot)
            instance.push.assert_called_once_with("/guest/node-1/application",
                                                 {name: (b"verified", 0o644) for name in package})
            provision, voter = [call.args for call in instance.docker.call_args_list if call.args[0] == "create"]
            for command in (provision, voter):
                self.assertIn("type=bind,src=/guest/node-1/application,dst=" + docker.NODE_APP + ",readonly", command)
                self.assertEqual(command[command.index("--entrypoint") + 1], docker.NODE_VOTER)
                self.assertEqual(command.count("--network"), 2)
            self.assertEqual(provision[-2:], ("provision", "/provision"))

            instance.docker.side_effect = ["123", f"{'9' * 64}  /proc/1/exe"]
            with self.assertRaisesRegex(lab.RunnerError, "Running Node voter executable differs"):
                docker_platform.identity(slot, "f" * 64)

    def test_guest_roles_stage_separately_from_the_native_roles(self):
        digests = {role: coverage.sha(role.encode()) for role in docker.NODE_BINARIES}
        app_digest = coverage.sha(b"verified archive")
        instance = mock.Mock()

        def image(*args):
            if args[0] == "cp":
                role = next(role for role, name in docker.NODE_BINARIES.items() if args[1].endswith("/" + name))
                Path(args[2]).write_bytes(role.encode())
            return "container"

        instance.docker.side_effect = image
        instance.run.side_effect = ["", "\n".join(f"{digest}  {role}" for role, digest in digests.items())]
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory)
            result = docker.stage_image(instance, "image", report, "/guest/report", digests,
                                        feature="javascript", application=app_digest)
            self.assertEqual(result, {**digests, "application": app_digest})
            self.assertEqual(sorted(path.name for path in (report / "binaries/javascript").iterdir()),
                             ["cli", "test", "voter"])
            self.assertIn("/guest/report/binaries/javascript", instance.run.call_args.args[0])
            with self.assertRaisesRegex(lab.RunnerError, "Node application must be a distinct verified artifact"):
                docker.stage_image(instance, "image", report, "/guest/report", digests,
                                   feature="javascript", application=digests["voter"])

    def test_node_execution_can_pass_only_as_a_diagnostic(self):
        platform = mock.Mock(name="docker")
        platform.name, platform.ident, platform.restarts, platform.journal_path = "docker", "node-test-1", {}, None
        platform.secret_values.return_value = []
        platform.stop.return_value = {slot: 0 for slot in range(3)}
        digests = {role: coverage.sha(role.encode()) for role in runner.ROLES}
        processes = [{"voter_sha256": digests["voter"]} for _ in range(3)]
        urls = [f"http://10.231.7.{10 + slot}:8080" for slot in range(3)]
        platform.deploy.return_value = (processes, [{"endpoints": {"public": url}} for url in urls], {})
        case = runner.NODE_STORAGE_PROBE
        output = f"{case}\n".encode()
        platform.run_test.return_value = (output, runner.PROBE_COMPLETION[case].encode(), 0)
        plan = next(execution for execution in runner.plan(runner.load_inventory(), [coverage.NODE_STORAGE_ENTRY], ["retry"])
                    if execution["name"].endswith("-umq1"))
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory)
            attempt = runner.run_execution(platform, report, runner.node_storage_probe(plan), digests, "a" * 40, False, 30)
            self.assertTrue(attempt["passed"])
            self.assertFalse(attempt["evidence"])
            self.assertEqual(attempt["argv"], ["binaries/javascript/test", case, *urls])
            with mock.patch.object(runner, "source_manifest", return_value={}):
                summary = runner.assemble(report)
            self.assertEqual((summary["status"], summary["cited_cells"]), ("diagnostic", 0))

    def test_the_driver_checks_exact_http_results_on_three_public_listeners(self):
        expected = [
            (0, "/cells/one", {"id": "original", "delta": 2}, 200, {"count": 2, "writes": 1}),
            (1, "/cells/two", {"id": "original", "delta": 5}, 200, {"count": 5, "writes": 1}),
            (2, "/cells/one", {"id": "next", "delta": 4}, 200, {"count": 6, "writes": 2}),
            (1, "/cells/one", {"id": "original", "delta": 2}, 200, {"count": 2, "writes": 1}),
            (2, "/cells/one", {"id": "original", "delta": 3}, 409, {"error": "operation identity conflict"}),
            (0, "/cells/one", None, 200, {"count": 6, "writes": 2}),
            (2, "/cells/two", None, 200, {"count": 5, "writes": 1}),
        ]
        seen = []

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                self.check(None)

            def do_POST(self):
                self.check(json.loads(self.rfile.read(int(self.headers["content-length"]))))

            def check(self, payload):
                observed = (self.server.slot, self.path, payload)
                row = expected[len(seen)]
                seen.append(observed)
                self.send_response(row[3] if observed == row[:3] else 500)
                self.end_headers()
                self.wfile.write(json.dumps(row[4], separators=(",", ":")).encode())

            def log_message(self, _format, *_args):
                pass

        urls = []
        for slot in range(3):
            server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
            server.slot = slot
            self.addCleanup(server.server_close)
            self.addCleanup(server.shutdown)
            threading.Thread(target=server.serve_forever, daemon=True).start()
            urls.append(f"http://127.0.0.1:{server.server_port}")
        script = coverage.ROOT / "tools/multi-raft/primitive_node_storage_test.sh"
        result = subprocess.run(["sh", script, runner.NODE_STORAGE_PROBE, *urls],
                                check=True, capture_output=True, text=True, timeout=10)
        self.assertEqual(seen, [row[:3] for row in expected])
        self.assertEqual(result.stdout.splitlines(), [runner.NODE_STORAGE_PROBE])
        self.assertIn(runner.PROBE_COMPLETION[runner.NODE_STORAGE_PROBE], result.stderr.splitlines())


class PlanningTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.inventory = runner.load_inventory()

    def test_default_batching_matches_the_design(self):
        executions = runner.plan(self.inventory)
        cells = sum(len(execution["cells"]) for execution in executions)
        self.assertEqual(cells, sum(1 for _ in coverage.cells(self.inventory)))
        self.assertEqual((len(executions), cells), (2920, 6056))
        self.assertEqual(max(len(execution["cells"]) for execution in executions), 5)

    def test_node_storage_probe_selects_one_diagnostic_configuration(self):
        executions = runner.plan(self.inventory, [coverage.NODE_STORAGE_ENTRY], ["retry"])
        selected = next(execution for execution in executions if execution["name"].endswith("-umq1"))
        probe = runner.node_storage_probe(selected)
        self.assertEqual(probe["case"], runner.NODE_STORAGE_PROBE)
        self.assertTrue(probe["diagnostic"])
        self.assertEqual(runner.execution_slots(probe), (3, 3))
        with self.assertRaisesRegex(lab.RunnerError, "needs the unmanaged materialized Quorum"):
            runner.node_storage_probe(next(execution for execution in executions if execution != selected))

    def test_hybrid_language_executions_use_their_own_feature_and_driver_path(self):
        expected_by_entry = {"cell-storage": 96, "alarms-cron": 96, "filesystem": 96, "websocket": 64,
                             "sql-binding": 48, "kv-binding": 48, "queue": 48, "http-rpc": 48,
                             "named-cell-bindings": 48}
        for language in ("javascript", "python"):
            entries = [f"{language}-{entry}" for entry in expected_by_entry]
            executions = runner.plan(self.inventory, entries=entries)
            self.assertEqual(len(executions), 592)
            counts = dict.fromkeys(expected_by_entry, 0)
            for execution in executions:
                self.assertEqual(execution["deployment"]["feature"], language)
                self.assertEqual(execution["deployment"]["backend"], "cell-group-raft")
                self.assertEqual(len(execution["cells"]), 1)
                self.assertEqual(execution["cells"][0]["configuration"]["path"], "sdk")
                base = execution["entry"].removeprefix(f"{language}-")
                counts[base] += 1
                self.assertIn(execution["scenario"], coverage.LANGUAGE_SCENARIOS[base])
            self.assertEqual(counts, expected_by_entry)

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

    def test_kv_uses_its_service_without_mutating_evidence_axes(self):
        paths = dict.fromkeys(("token", "version_key", "ca", "certificate", "key"), "/fixture/key")
        for entry in ("sql-binding", "kv-binding"):
            execution = runner.plan(self.inventory, [entry], ["retry"])[0]
            deployment = runner.voter_deployment(execution)
            config = lab.slot_configuration(0, "managed", deployment, paths, {}, "ingress", None, [])
            self.assertNotIn("binding", execution["deployment"])
            self.assertEqual(config.get("binding"), "kv" if entry == "kv-binding" else None)

    def test_kv_probe_reuses_one_deployment_without_claiming_evidence(self):
        execution = runner.plan(self.inventory, ["kv-binding"], ["retry"])[0]
        probe = runner.kv_probe(execution)
        self.assertTrue(probe["diagnostic"])
        self.assertEqual(probe["case"], runner.KV_PUBLIC_PROBE)
        self.assertEqual(probe["deployment"], execution["deployment"])
        self.assertEqual(probe["cells"], execution["cells"])
        with self.assertRaisesRegex(lab.RunnerError, "needs a KV retry deployment"):
            runner.kv_probe(runner.plan(self.inventory, ["sql-binding"], ["retry"])[0])

        output = (f"running 1 test\ntest {probe['case']} ... ok\n"
                  "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 123 filtered out;\n")
        coverage.exact_test(output, probe["case"], None)
        marker = dict.fromkeys(("cell", "source_revision", "configuration", "observations_sha256", "ledger_sha256"), "test")
        with self.assertRaisesRegex(coverage.CoverageError, "diagnostic must not emit evidence"):
            coverage.exact_test(f"{output}cellar_primitive_evidence {json.dumps(marker)}\n", probe["case"], None)

    def test_sql_diagnostics_select_only_their_owned_fault_steps(self):
        executions = runner.plan(self.inventory, ["sql-binding"], ["leader"])
        managed = next(plan for plan in executions if plan["deployment"]["namespace"] == "managed")
        unmanaged = next(plan for plan in executions if plan["deployment"]["namespace"] == "unmanaged")
        with self.assertRaisesRegex(lab.RunnerError, "needs a fault driver"):
            runner.execution_slots(managed)
        with self.assertRaisesRegex(lab.RunnerError, "needs a managed namespace"):
            runner.sql_probe(unmanaged, replace=True)
        for planned, replace, case, slots in (
                (managed, False, runner.SQL_MINORITY_PROBE, (3, 3)),
                (unmanaged, False, runner.SQL_MINORITY_PROBE, (3, 3)),
                (managed, True, runner.SQL_REPLACEMENT_PROBE, (4, 3))):
            with self.subTest(planned=planned["name"], replace=replace):
                probe = runner.sql_probe(planned, replace)
                self.assertTrue(probe["diagnostic"])
                self.assertEqual(probe["case"], case)
                self.assertEqual(probe["cells"], planned["cells"])
                self.assertEqual(runner.execution_slots(probe), slots)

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

    def provision(self):
        operator = lab.Operator(self.execute, self.put, "http://10.0.0.10:8091", "t" * 64)
        operator.provision(["a" * 32, "b" * 32, "e" * 32], lambda index, revision: f"/cli/capacity-{index}.json")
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

    def test_a_failed_call_is_replayed_exactly(self):
        self.failures["first-group apply"] = 2
        argvs = self.provision()
        applies = [argv for argv in argvs if argv[2:4] == ["first-group", "apply"]]
        self.assertEqual(len(applies), 4)
        self.assertEqual(applies[0], applies[1])
        self.assertEqual(applies[1], applies[2])

    def test_the_token_reaches_the_cli_only_through_its_environment(self):
        self.provision()
        for argv, environment in self.calls:
            self.assertNotIn("t" * 64, " ".join(argv))
            self.assertEqual(environment, {"CELLAR_ADMIN_TOKEN": "t" * 64})
            self.assertTrue(argv[:2] == ["raft", "fleet"] and "--json" in argv and "--admin-url" in argv)


class DockerContractTests(unittest.TestCase):
    """Each voter container's constraints and its process record."""

    CONTAINER = "f" * 64
    LIMITS = {"cpu.max": "100000 100000", "memory.max": str(3 * 1024 ** 3), "memory.swap.max": "0",
              "memory.current": "1"}

    def test_live_replacement_overlap_charges_four_voters(self):
        class Lab:
            def docker(self, *args):
                if args[0] != "info":
                    raise AssertionError("preflight must refuse before opening the lab")
                return f"linux 2 6 {12 * 1024 ** 3}"

        with self.assertRaisesRegex(lab.RunnerError, "14.5 GiB for 4 voters"):
            docker.preflight(Lab(), "unused", "unused", {}, voter_slots=4)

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
            platform.storage_prefix, platform.storage_network = "10.231.8", "n-objects"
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
        self.assertEqual([options[n + 1] for n, flag in enumerate(options) if flag == "--network"],
                         ["name=n,ip=10.231.7.11", "name=n-objects,ip=10.231.8.11"])
        self.assertEqual(value("--listen"), "10.231.7.11:8080")
        self.assertEqual(value("--endpoint"), "http://10.231.8.2:9000")
        self.assertIn("io.cellar.primitive.run=sql-binding-retry-mms1-1", options)
        for secret in platform.secret_values():
            self.assertNotIn(secret, " ".join(options))
        self.assertEqual(environment["AWS_SECRET_ACCESS_KEY"], platform.secrets["secret"])

    def test_standby_is_measured_and_stopped_before_its_daemon_is_armed(self):
        actions = []
        container = self.CONTAINER
        limits = self.LIMITS

        class Lab:
            def docker(self, *args, environment=None, timeout=600):
                actions.append(args)
                if args[0] == "inspect":
                    return "123" if args[2] == "{{.State.Pid}}" else "false 0"
                return container

            def run(self, script, timeout=900):
                actions.append(script)
                if "/proc/123/cgroup" in script:
                    return "\n".join([f"/system.slice/docker-{container}.scope",
                                      *(f"{name} {value}" for name, value in limits.items())])
                return ""

        with tempfile.TemporaryDirectory() as directory:
            platform = docker.Docker(Lab(), "sha256:" + "1" * 64, "/guest", Path(directory) / "p", "managed",
                                     {"image": "materialized", "minimum": "s3"}, "sql-binding-leader-mms1-1")
            platform.prefix, platform.network_name, platform.bucket, platform.user = "10.231.7", "n", "b", "501:20"
            platform.storage_prefix, platform.storage_network = "10.231.8", "n-objects"
            standby = {"slot": 3, "role": "standby", "disk": "/guest/slot-3", "identity": {"label": "primitive-3"}}
            platform.create(standby)
            process = platform.observe_standby(standby, "1" * 64)

        create, unarmed, start, ready, pid, cgroup, stop, stopped, arm = actions
        self.assertIn(f"{docker.SLOT_ROLE}=standby", create)
        self.assertEqual(create[create.index("--entrypoint") + 1], "/bin/sh")
        self.assertIn("sleep infinity &", create[create.index("-c") + 1])
        self.assertEqual(unarmed, "test ! -e /guest/slot-3/start-voter && test ! -e /guest/slot-3/start-voter.measuring")
        self.assertEqual(start, ("start", container))
        self.assertIn("while [ ! -f /guest/slot-3/start-voter.measuring ]", ready)
        self.assertEqual(pid, ("inspect", "--format", "{{.State.Pid}}", container))
        self.assertIn("/proc/123/cgroup", cgroup)
        self.assertEqual(stop, ("stop", "--time", "5", container))
        self.assertIn("{{.State.Running}} {{.State.ExitCode}}", stopped)
        self.assertEqual(arm, "test ! -e /guest/slot-3/start-voter.measuring && umask 077 && touch /guest/slot-3/start-voter")
        self.assertEqual(process["cgroup"], f"/system.slice/docker-{container}.scope")

    def test_storage_bridge_is_internal_and_owns_the_rustfs_endpoint(self):
        commands = []

        class Lab:
            def docker(self, *args, **options):
                commands.append(args)
                return {("network", "ls"): "existing", ("network", "inspect"): "10.231.2.0/24"}.get(
                    args[:2], "c" * 64)

        with tempfile.TemporaryDirectory() as directory, \
                mock.patch.object(docker, "probe_bucket", return_value="b"), \
                mock.patch.object(docker, "free_ports", return_value=[35001]):
            platform = docker.Docker(Lab(), "sha256:" + "1" * 64, "/guest", Path(directory) / "p", "managed",
                                     {"image": "materialized", "minimum": "s3"}, "synthetic")
            platform.network()
            store = platform.start_rustfs()

        _, _, primary, secondary, rustfs = commands
        self.assertEqual((primary[-1], secondary[-1]), ("cprim-synthetic", "cprim-synthetic-objects"))
        self.assertIn("--internal", secondary)
        self.assertEqual(store["endpoint"], "http://10.231.3.2:9000")
        self.assertIn("name=cprim-synthetic-objects,ip=10.231.3.2", rustfs)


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
            (report / "executions/x-1/journal.jsonl").write_text("{\"Action\":\"start\"}\n")
            attempt = {"execution": "x-1", "cells": [cell["cell"] for cell in planned["cells"]], "passed": True,
                       "evidence": True, "source_revision": "a" * 40, "exit_code": 0,
                       "argv": ["binaries/native/test", planned["case"], "--exact", "--test-threads=1",
                                "--nocapture"], "checks": {path: {"passed": True} for path in contexts}}
            failed = {**attempt, "execution": "y-1", "cells": ["sql-binding/never-passed"], "passed": False,
                      "evidence": False}
            probe = {**attempt, "execution": "probe-1", "cells": ["kv-binding/probe"], "diagnostic": True,
                     "source_revision": "b" * 40}
            (report / "attempts.json").write_text(json.dumps([attempt, attempt, failed, probe]))
            with mock.patch.object(runner, "source_manifest", return_value={"Cargo.toml": "a" * 64}):
                summary = runner.assemble(report)
            value = json.loads((report / "report.json").read_text())
        self.assertEqual(set(value), set("format status source_revision source_inputs_sha256 contracts binaries "
                                         "runs".split()))
        self.assertEqual((summary["status"], summary["cited_cells"]), ("failed", 3))
        self.assertEqual(summary["attempted_cells"], 4)
        self.assertEqual(sorted(run["cell"] for run in value["runs"]), sorted(attempt["cells"]))
        for run in value["runs"]:
            self.assertEqual(set(run), set("cell case configuration binaries command journal observations ledger".split()))
            self.assertEqual(run["journal"]["path"], "executions/x-1/journal.jsonl")
            self.assertEqual(set(run["binaries"]), set(runner.ROLES))
        self.assertEqual({binary["role"] for binary in value["binaries"]}, set(runner.ROLES))


if __name__ == "__main__":
    unittest.main()
