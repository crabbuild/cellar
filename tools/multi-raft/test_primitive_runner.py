# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Runner planning, plan writing, platforms' identities, CLI provisioning and assembly.

No process or container starts here."""

from collections import Counter
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import product
from pathlib import Path
import signal
import subprocess
import tempfile
from types import SimpleNamespace
import threading
import unittest
from unittest.mock import MagicMock, patch
from unittest import mock

import primitive_coverage as coverage
import primitive_control as control
import primitive_docker as docker
import primitive_disaster as disaster
import primitive_lab as lab
import primitive_node_inventory as node_inventory
import primitive_runner as runner


class Case12ProbeTests(unittest.TestCase):
    def test_retry_probe_keeps_matrix_axes_and_refuses_other_scenarios(self):
        inventory = runner.load_inventory()
        executions = runner.plan(inventory, entries={"auxiliary", "codecs"}, scenarios={"retry"})
        self.assertEqual(len(executions), 32)
        self.assertEqual(sum(len(execution["cells"]) for execution in executions), 64)
        for planned in executions:
            probe = runner.case12_retry_probe(planned)
            self.assertTrue(probe["diagnostic"])
            self.assertEqual(probe["cells"], planned["cells"])
            self.assertEqual(probe["deployment"], planned["deployment"])
            self.assertTrue(runner.voter_deployment(probe)["case12"])
            self.assertNotIn("case12", runner.voter_deployment(planned))
        for planned in runner.plan(inventory, entries={"auxiliary", "codecs"}, scenarios={"compatibility"}):
            with self.assertRaisesRegex(lab.RunnerError, "needs a native auxiliary or codecs retry deployment"):
                runner.case12_retry_probe(planned)


class SourceManifestTests(unittest.TestCase):
    def test_manifest_hashes_archived_sources_and_follows_tracked_links(self):
        with tempfile.TemporaryDirectory() as directory:
            repository = Path(directory)
            subprocess.run(["git", "init", "-q"], cwd=repository, check=True)
            for name in ["Cargo.toml", "Cargo.lock", "crates/source", "vendor/source",
                         "examples/source", "tools/source", "packages/cellule-sdk/index.d.ts"]:
                path = repository / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(name.encode())
            (repository / "examples/link").symlink_to("../crates/source")
            (repository / ".gitignore").write_text("*.bundle.js\n")
            subprocess.run(["git", "add", "."], cwd=repository, check=True)
            subprocess.run(["git", "-c", "user.name=Cellule Test", "-c",
                            "user.email=cellule-test@example.invalid", "-c", "commit.gpgsign=false",
                            "commit", "-qm", "source"], cwd=repository, check=True)
            revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repository, text=True).strip()
            (repository / "crates/source").write_bytes(b"local change")
            (repository / "examples/generated.bundle.js").write_bytes(b"generated")

            manifest = runner.source_manifest(repository, revision)
            self.assertEqual(manifest["crates/source"], coverage.sha(b"crates/source"))
            self.assertEqual(manifest["examples/link"], manifest["crates/source"])
            self.assertEqual(manifest["packages/cellule-sdk/index.d.ts"],
                             coverage.sha(b"packages/cellule-sdk/index.d.ts"))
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
            commit = ["git", "-c", "user.name=Cellule Test", "-c", "user.email=cellule-test@example.invalid",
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
        qualification = "0"
        compiled_digest = "e" * 64

        def image(*args):
            if args[0] == "info":
                return f"linux 2 8 {16 * 1024 ** 3}"
            if args[0] == "ps":
                return ""
            if args[0] == "image":
                return qualification if docker.SQL_REPLY_LOSS_LABEL in args[-2] else revision
            path = args[-1]
            if path.endswith(docker.MANIFEST):
                return "\n".join(f"{digest}  {name}" for name, digest in sources.items())
            if path.endswith("/node-inventory.json"):
                return json.dumps(inventory)
            if path == executable:
                return f"{'c' * 64}  {executable}"
            if path.endswith("/" + docker.BINARIES["test"]):
                return f"{compiled_digest}  {path}"
            role = next(role for role, name in docker.NODE_BINARIES.items() if path.endswith("/" + name))
            return f"{digests[role]}  {path}"

        lab_image = mock.Mock()
        lab_image.docker.side_effect = image
        options = (lab_image, "sha256:" + "1" * 64, revision, sources)
        self.assertEqual(docker.preflight(*options, feature="javascript"), digests)
        compiled = {"feature": "javascript", "guest_storage_retry": True, "sql_child_reply": True}
        with self.assertRaisesRegex(lab.RunnerError, "SQL reply-loss build mode"):
            docker.preflight(*options, **compiled)
        qualification = "1"
        self.assertEqual(docker.preflight(*options, **compiled), {**digests, "test": compiled_digest})
        with self.assertRaisesRegex(lab.RunnerError, "SQL reply-loss build mode"):
            docker.preflight(*options, feature="javascript")
        qualification = "0"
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
                self.assertEqual(command[command.index("--entrypoint") + 1],
                                 f"/usr/local/bin/{docker.NODE_BINARIES['voter']}")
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

    def test_guest_storage_can_pass_only_as_a_diagnostic(self):
        platform = mock.Mock(name="docker")
        platform.name, platform.ident, platform.restarts, platform.journal_path = "docker", "node-test-1", {}, None
        platform.secret_values.return_value = []
        platform.stop.return_value = {slot: 0 for slot in range(3)}
        digests = {role: coverage.sha(role.encode()) for role in runner.ROLES}
        processes = [{"id": str(slot) * 64, "voter_sha256": digests["voter"]} for slot in range(3)]
        urls = [f"http://10.231.7.{10 + slot}:8080" for slot in range(3)]
        slots = [{"slot": slot, "process": processes[slot]["id"], "endpoints": {"public": url}}
                 for slot, url in enumerate(urls)]
        platform.deploy.return_value = (processes, slots, {})
        inventory = runner.load_inventory()
        for runtime, case in runner.STORAGE_PROBES.items():
            with self.subTest(runtime=runtime), tempfile.TemporaryDirectory() as directory:
                feature = docker.GUEST_FEATURES[runtime]
                plan = next(execution for execution in runner.plan(inventory, [f"{feature}-cell-storage"], ["retry"])
                            if execution["name"].endswith("-umq1"))
                output = f"{case}\n".encode()
                platform.run_test.return_value = (output, runner.PROBE_COMPLETION[case].encode(), 0)
                report = Path(directory)
                attempt = runner.run_execution(platform, report, runner.storage_probe(plan, runtime),
                                                digests, "a" * 40, False, 30)
                self.assertTrue(attempt["passed"])
                self.assertFalse(attempt["evidence"])
                self.assertEqual(attempt["argv"], [f"binaries/{feature}/test", case, *urls])
                with mock.patch.object(runner, "source_manifest", return_value={}):
                    summary = runner.assemble(report)
                self.assertEqual((summary["status"], summary["cited_cells"]), ("diagnostic", 0))

    def test_the_driver_checks_exact_http_results_on_three_public_listeners(self):
        expected = [
            (0, "/cells/one", {"id": "original", "delta": 2}, 200, {"count": 2, "writes": 1}),
            (1, "/peer-cells/one", {"id": "original", "delta": 5}, 200, {"count": 5, "writes": 1}),
            (2, "/cells/one", {"id": "next", "delta": 4}, 200, {"count": 6, "writes": 2}),
            (1, "/cells/one", {"id": "original", "delta": 2}, 200, {"count": 2, "writes": 1}),
            (2, "/cells/one", {"id": "original", "delta": 3}, 409, {"error": "operation identity conflict"}),
            (0, "/cells/one", None, 200, {"count": 6, "writes": 2}),
            (2, "/peer-cells/one", None, 200, {"count": 5, "writes": 1}),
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
        for runtime, case in runner.STORAGE_PROBES.items():
            with self.subTest(runtime=runtime):
                seen.clear()
                result = subprocess.run(["sh", script, case, *urls], check=True, capture_output=True,
                                        text=True, timeout=10)
                self.assertEqual(seen, [row[:3] for row in expected])
                self.assertEqual(result.stdout.splitlines(), [case])
                self.assertIn(runner.PROBE_COMPLETION[case], result.stderr.splitlines())

    def test_javascript_retry_runs_the_compiled_case_and_requires_joined_voters(self):
        plan = next(execution for execution in runner.plan(runner.load_inventory(), ["javascript-cell-storage"], ["retry"])
                    if execution["name"].endswith("-umq1"))
        digests = {role: coverage.sha(role.encode()) for role in runner.ROLES}
        processes = [{"id": str(slot) * 64, "voter_sha256": digests["voter"]} for slot in range(3)]
        slots = [{"slot": slot, "process": process["id"]} for slot, process in enumerate(processes)]
        for runtime in ("Node", "V8"):
            compiled = runner.guest_storage_retry(plan, runtime)
            for exits, evidence in (({0: 0, 1: 0, 2: 0}, True), ({0: 0, 1: 1, 2: 0}, False)):
                with tempfile.TemporaryDirectory() as directory, self.subTest(runtime=runtime, exits=exits):
                    platform = mock.Mock(name="docker")
                    platform.name, platform.ident, platform.restarts = "docker", "guest-retry-1", {}
                    platform.journal_path = None
                    platform.secret_values.return_value = []
                    platform.stop.return_value = exits
                    platform.deploy.return_value = (processes, slots, {})
                    platform.run_test.return_value = (b"evidence marker\n", b"", 0)
                    with mock.patch.object(runner, "check_cells", return_value={"context": {"passed": True}}):
                        attempt = runner.run_execution(platform, Path(directory), compiled, digests, "a" * 40, False, 30)
                    self.assertEqual(attempt["argv"], ["binaries/javascript/test", plan["case"], "--exact",
                                                       "--test-threads=1", "--nocapture"])
                    self.assertEqual(attempt["evidence"], evidence)
                    self.assertFalse(attempt["diagnostic"])


class V8StorageTests(unittest.TestCase):
    def test_v8_build_outputs_are_staged_from_the_checked_image(self):
        paths = set(coverage.V8_STORAGE_INPUTS.values()) | {coverage.V8_STORAGE_LOCK, docker.GUEST_DRIVER}
        sources = {path: coverage.sha(path.encode()) for path in paths}
        bundle = b"var CelluleApp = {};"
        inventory = {"format": 1, "engine": "v8@152.2.0", "profile": "cellule-buffered-v1",
                     "package_lock_sha256": sources[coverage.V8_STORAGE_LOCK],
                     "inputs": sorted(coverage.V8_STORAGE_INPUTS), "bundle_sha256": coverage.sha(bundle)}
        package = {"app.bundle.js": bundle, "app.bundle.js.json": json.dumps(inventory).encode(),
                   "v8-source.sha256": "".join(f"{digest}  {path}\n" for path, digest in sorted(sources.items())
                                               if path.startswith(coverage.V8_STORAGE_SOURCE_PREFIXES)).encode()}
        digests = {"voter": "a" * 64, "cli": "b" * 64, "test": sources[docker.GUEST_DRIVER]}
        revision = "f" * 40
        immutable_image = "sha256:" + "1" * 64
        instance = mock.Mock()

        def image(*args):
            if args[0] == "info":
                return f"linux 2 8 {16 * 1024 ** 3}"
            if args[0] == "ps":
                return ""
            if args[0] == "image":
                return "0" if docker.SQL_REPLY_LOSS_LABEL in args[-2] else revision
            if args[0] in {"create", "rm"}:
                return "container"
            if args[0] == "cp":
                prefix, name = args[1].rsplit("/", 1)
                self.assertEqual(prefix, f"container:{docker.V8_PACKAGE}")
                Path(args[2]).write_bytes(package[name])
                return ""
            path = args[-1]
            if path.endswith(docker.MANIFEST):
                return "\n".join(f"{digest}  {name}" for name, digest in sources.items())
            role = next(role for role, name in docker.V8_BINARIES.items() if path.endswith("/" + name))
            return f"{digests[role]}  {path}"

        instance.docker.side_effect = image
        self.assertEqual(docker.preflight(instance, immutable_image, revision, sources,
                                          feature="javascript", runtime="V8"), digests)
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory)
            role = runner.stage_v8_guest(instance, immutable_image, report, revision, sources)
            self.assertEqual(role["id"], "javascript-v8-storage-application")
            self.assertEqual(role["source_revision"], revision)
            self.assertEqual(role["build"]["image"], immutable_image)
            archive = coverage.Artifacts(report).bytes(role["artifact"])
            self.assertEqual(coverage.verify_javascript_storage(archive, sources), package)
            self.assertEqual(runner.stage_v8_guest(instance, immutable_image, report, revision, sources), role)
            with self.assertRaisesRegex(coverage.CoverageError, "build inputs differ from committed source"):
                coverage.verify_javascript_storage(archive, {**sources, coverage.V8_STORAGE_INPUTS["app.mjs"]: "c" * 64})
            with self.assertRaisesRegex(coverage.CoverageError, "build inputs differ from committed source"):
                coverage.verify_v8_storage(archive, {**sources, coverage.V8_STORAGE_LOCK: "c" * 64})
            package["app.bundle.js"] += b"tamper"
            with self.assertRaisesRegex(coverage.CoverageError, "bundle SHA-256"):
                runner.stage_v8_guest(instance, immutable_image, report, revision, sources)

    def test_v8_uses_the_same_bundle_in_provisioning_and_on_running_voters(self):
        with tempfile.TemporaryDirectory() as directory:
            instance = mock.Mock()
            instance.docker.side_effect = lambda action, *_args, **_kwargs: "exited 0" if action == "inspect" else "a" * 64
            package = {name: b"verified" for name in coverage.V8_STORAGE_FILES}
            platform = docker.Docker(instance, "sha256:" + "1" * 64, "/guest", Path(directory) / "private",
                                     "unmanaged", {"feature": "javascript"}, "v8-1", package_files=package, runtime="V8")
            platform.prefix, platform.storage_prefix = "10.231.7", "10.231.8"
            platform.network_name, platform.storage_network = "peer", "objects"
            platform.user, platform.bucket = "1000:1000", "isolated"
            slot = {"slot": 0, "disk": "/guest/v8-1/slot-0", "identity": {"label": "primitive-0"}}
            platform.voters = [slot]
            platform.provision()
            platform.create(slot)
            instance.push.assert_called_once_with("/guest/v8-1/application",
                                                 {name: (b"verified", 0o644) for name in package})
            calls = [call for call in instance.docker.call_args_list if call.args[0] == "create"]
            self.assertEqual(len(calls), 2)
            for call in calls:
                self.assertIn(f"type=bind,src=/guest/v8-1/application,dst={docker.V8_APP},readonly", call.args)
                self.assertEqual(call.args[call.args.index("--entrypoint") + 1],
                                 f"/usr/local/bin/{docker.V8_BINARIES['voter']}")
                self.assertEqual(call.kwargs["environment"]["CELLULE_PRIMITIVE_JAVASCRIPT_BUNDLE"], docker.V8_BUNDLE)
            voter_sha = "f" * 64
            instance.docker.side_effect = ["123", f"{voter_sha}  /proc/1/exe", f"{'9' * 64}  {docker.V8_BUNDLE}"]
            with self.assertRaisesRegex(lab.RunnerError, "Running V8 bundle differs"):
                platform.identity(slot, voter_sha)


class PythonStorageTests(unittest.TestCase):
    def test_python_package_binds_the_inventory_to_the_committed_application(self):
        package = {name: (coverage.ROOT / path).read_bytes() for name, path in coverage.PYTHON_STORAGE_INPUTS.items()}
        descriptor = json.loads(package["python_descriptor.json"])
        sources = {path: coverage.sha(package[name]) for name, path in coverage.PYTHON_STORAGE_INPUTS.items()}
        sources[docker.GUEST_DRIVER] = coverage.sha(b"committed driver")
        inventory = {"format": 1, "target": "aarch64-unknown-linux-gnu", "version": "3.14.5",
                     "soabi": "cpython-314-aarch64-linux-gnu", "home": "/usr/local",
                     "executable": "/usr/local/bin/python3.14", "module_paths": [],
                     "source": {"filename": "app.py", "sha256": coverage.sha(package["app.py"]),
                                "descriptor": descriptor["handlers"], "distributions": []},
                     "files": {"/usr/local/bin/python3.14": {"kind": "file"}},
                     "prerequisites": {"format": 1}}
        package["python-inventory.json"] = json.dumps(inventory).encode()
        instance = mock.Mock()
        revision = "a" * 40
        immutable_image = "sha256:" + "1" * 64
        digests = {"voter": "e" * 64, "cli": "f" * 64, "test": sources[docker.GUEST_DRIVER]}

        def image(action, *args):
            if action == "info":
                return f"linux 2 8 {16 * 1024 ** 3}"
            if action == "ps":
                return ""
            if action == "image":
                return "0" if docker.SQL_REPLY_LOSS_LABEL in args[-2] else revision
            if action in {"create", "rm"}:
                return "container"
            if action == "run":
                prefix, name = args[-1].rsplit("/", 1)
                self.assertEqual(prefix, docker.PYTHON_BIN)
                if name == docker.MANIFEST:
                    return "\n".join(f"{digest}  {path}" for path, digest in sources.items())
                role = next(role for role, binary in docker.PYTHON_BINARIES.items() if binary == name)
                return f"{digests[role]}  {args[-1]}"
            self.assertEqual(action, "cp")
            prefix, name = args[0].rsplit("/", 1)
            self.assertEqual(prefix, f"container:{docker.PYTHON_BIN}/python-package")
            Path(args[1]).write_bytes(package[name])
            return ""

        instance.docker.side_effect = image
        self.assertEqual(docker.preflight(instance, immutable_image, revision, sources,
                                          feature="python", runtime="CPython"), digests)
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory)
            role = runner.stage_python_guest(instance, immutable_image, report, revision, sources)
            self.assertEqual(role["id"], "python-cpython-storage-application")
            self.assertEqual(role["feature"], "python")
            self.assertEqual(role["artifact"]["path"], "binaries/python/application.tar")
            self.assertEqual(role["build"]["image"], immutable_image)
            archive = coverage.Artifacts(report).bytes(role["artifact"])
            self.assertEqual(coverage.verify_python_storage(archive, sources), package)

            with self.assertRaisesRegex(coverage.CoverageError, "differs from committed source"):
                coverage.verify_python_storage(archive, {**sources, coverage.PYTHON_STORAGE_INPUTS["app.py"]: "c" * 64})
            del inventory["source"]["descriptor"]["cells"]["StoragePeer"]
            package["python-inventory.json"] = json.dumps(inventory).encode()
            with self.assertRaisesRegex(coverage.CoverageError, "inventory describes a different application"):
                runner.stage_python_guest(instance, immutable_image, report, revision, sources)
            inventory["source"]["descriptor"]["cells"]["StoragePeer"] = ["fetch"]
            inventory["source"]["descriptor"]["initial_reads"]["StoragePeer"]["fetch"] = ["count"]
            package["python-inventory.json"] = json.dumps(inventory).encode()
            with self.assertRaisesRegex(coverage.CoverageError, "inventory describes a different application"):
                runner.stage_python_guest(instance, immutable_image, report, revision, sources)
            inventory["source"]["descriptor"]["initial_reads"]["StoragePeer"]["fetch"] = ["count", "storage-marker"]
            inventory["soabi"] = "cpython-314-x86_64-linux-gnu"
            package["python-inventory.json"] = json.dumps(inventory).encode()
            with self.assertRaisesRegex(coverage.CoverageError, "Unexpected CPython storage inventory layout"):
                runner.stage_python_guest(instance, immutable_image, report, revision, sources)
            inventory["soabi"] = "cpython-314-aarch64-linux-gnu"
            inventory["source"]["sha256"] = "d" * 64
            package["python-inventory.json"] = json.dumps(inventory).encode()
            with self.assertRaisesRegex(coverage.CoverageError, "inventory describes a different application"):
                runner.stage_python_guest(instance, immutable_image, report, revision, sources)

    def test_python_passes_the_same_bound_inventory_to_provision_and_voter(self):
        with tempfile.TemporaryDirectory() as directory:
            instance = mock.Mock()
            instance.docker.side_effect = lambda action, *_args, **_kwargs: "exited 0" if action == "inspect" else "a" * 64
            package = {name: b"verified" for name in coverage.PYTHON_STORAGE_FILES}
            platform = docker.Docker(instance, "sha256:" + "1" * 64, "/guest", Path(directory) / "private",
                                     "unmanaged", {"feature": "python"}, "python-1",
                                     package_files=package, runtime="CPython")
            platform.prefix, platform.storage_prefix = "10.231.7", "10.231.8"
            platform.network_name, platform.storage_network = "peer", "objects"
            platform.user, platform.bucket = "1000:1000", "isolated"
            slot = {"slot": 0, "disk": "/guest/python-1/slot-0", "identity": {"label": "primitive-0"}}
            platform.voters = [slot]
            platform.provision()
            platform.create(slot)
            calls = [call for call in instance.docker.call_args_list if call.args[0] == "create"]
            self.assertEqual(len(calls), 2)
            for call in calls:
                self.assertIn(f"type=bind,src=/guest/python-1/application,dst={docker.PYTHON_APP},readonly",
                              call.args)
                self.assertEqual(call.args[call.args.index("--entrypoint") + 1],
                                 f"{docker.PYTHON_BIN}/{docker.PYTHON_BINARIES['voter']}")
                self.assertEqual(call.kwargs["environment"]["CELLULE_PRIMITIVE_PYTHON_INVENTORY_SHA256"],
                                 coverage.sha(package["python-inventory.json"]))
            voter_sha = "f" * 64
            instance.docker.side_effect = ["123", f"{voter_sha}  /proc/1/exe",
                                           f"{'9' * 64}  {docker.PYTHON_INVENTORY}"]
            with self.assertRaisesRegex(lab.RunnerError, "Running CPython inventory differs"):
                platform.identity(slot, voter_sha)


class PlanningTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.inventory = runner.load_inventory()

    def test_default_batching_matches_the_design(self):
        executions = runner.plan(self.inventory)
        cells = sum(len(execution["cells"]) for execution in executions)
        self.assertEqual(cells, sum(1 for _ in coverage.cells(self.inventory)))
        self.assertEqual((len(executions), cells), (6188, 13052))
        for execution in executions:
            scenario = execution["scenario"]
            if scenario in coverage.SCOPED_SCENARIOS:
                for cell in execution["cells"]:
                    self.assertEqual(tuple(cell["faults"]), coverage.SCOPED_SCENARIOS[scenario][1])
        self.assertEqual(max(len(execution["cells"]) for execution in executions), 5)

    def test_guest_storage_probes_select_one_diagnostic_configuration(self):
        for runtime, case in runner.STORAGE_PROBES.items():
            with self.subTest(runtime=runtime):
                executions = runner.plan(self.inventory, [f"{docker.GUEST_FEATURES[runtime]}-cell-storage"], ["retry"])
                selected = next(execution for execution in executions if execution["name"].endswith("-umq1"))
                other = next(execution for execution in executions if execution != selected)
                probe = runner.storage_probe(selected, runtime)
                self.assertEqual(probe["case"], case)
                self.assertTrue(probe["diagnostic"])
                self.assertEqual(runner.execution_slots(probe), (3, 3))
                with self.assertRaisesRegex(lab.RunnerError, "needs the unmanaged materialized Quorum"):
                    runner.storage_probe(other, runtime)

    def test_guest_storage_retry_selects_supported_profiles(self):
        for runtime, feature in docker.GUEST_FEATURES.items():
            entry = f"{feature}-cell-storage"
            expected = {f"{entry}-retry-{namespace}{image}{minimum}{occupancy}"
                        for namespace, image, minimum, occupancy in product("mu", "me", "qs", (1, 2))}
            plans = runner.plan(self.inventory, [entry], ["retry"])
            self.assertEqual(len(plans), 16)
            selected = set()
            for plan in plans:
                with self.subTest(runtime=runtime, profile=plan["name"]):
                    compiled = runner.guest_storage_retry(plan, runtime)
                    selected.add(compiled["name"])
                    self.assertEqual(compiled["case"], "primitives_storage_sql_kv_atomicity")
                    self.assertEqual(compiled["guest_storage_retry"], runtime)
                    self.assertEqual(runner.execution_slots(compiled), (3, 3))
                    self.assertNotIn("diagnostic", compiled)
                    deployment = runner.voter_deployment(compiled)
                    self.assertTrue(deployment["guest_storage_retry"])
                    self.assertEqual({key: deployment[key] for key in runner.SHARED}, plan["deployment"])
            self.assertEqual(selected, expected)

    def test_guest_storage_leader_selects_managed_profiles(self):
        for runtime, feature in docker.GUEST_FEATURES.items():
            entry = f"{feature}-cell-storage"
            plans = runner.plan(self.inventory, [entry], ["leader"])
            self.assertEqual(len(plans), 16)
            selected = set()
            for plan in plans:
                with self.subTest(runtime=runtime, profile=plan["name"]):
                    if plan["deployment"]["namespace"] != "managed":
                        with self.assertRaisesRegex(lab.RunnerError, "one managed SDK storage leader cell"):
                            runner.guest_storage_leader(plan, runtime)
                        continue
                    compiled = runner.guest_storage_leader(plan, runtime)
                    selected.add(compiled["name"])
                    self.assertEqual(compiled["case"], "primitives_leader_loss_quorum_refusal_and_restart")
                    self.assertEqual(compiled["guest_storage_leader"], runtime)
                    self.assertEqual(runner.execution_slots(compiled), (4, 3))
                    self.assertNotIn("diagnostic", compiled)
                    deployment = runner.voter_deployment(compiled)
                    self.assertTrue(deployment["guest_storage_retry"])
                    self.assertEqual({key: deployment[key] for key in runner.SHARED}, plan["deployment"])
            self.assertEqual(selected, {f"{entry}-leader-m{image}{minimum}{occupancy}"
                                        for image, minimum, occupancy in product("me", "qs", (1, 2))})
        retry = runner.plan(self.inventory, ["javascript-cell-storage"], ["retry"])[0]
        with self.assertRaisesRegex(lab.RunnerError, "one managed SDK storage leader cell"):
            runner.guest_storage_leader(retry, "Node")
        python = runner.plan(self.inventory, ["python-cell-storage"], ["leader"])[0]
        with self.assertRaisesRegex(lab.RunnerError, "one managed SDK storage leader cell"):
            runner.guest_storage_leader(python, "V8")

    def test_guest_storage_leader_without_selection_has_no_standby_driver(self):
        plan = next(plan for plan in runner.plan(self.inventory, ["javascript-cell-storage"], ["leader"])
                    if plan["deployment"]["namespace"] == "managed")
        with self.assertRaisesRegex(lab.RunnerError, "still needs a fault driver"):
            runner.execution_slots(plan)

    def test_guest_storage_retry_reuses_one_package_for_serial_profiles(self):
        for runtime, option, live in (("Node", "node", False), ("V8", "v8", False),
                                      ("CPython", "python", False), ("Node", "node", True)):
            with self.subTest(runtime=runtime, live=live), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                feature = docker.GUEST_FEATURES[runtime]
                entry = f"{feature}-cell-storage"
                plans = runner.plan(self.inventory, [entry], ["retry"])
                self.assertEqual(len(plans), 16)
                argv = ["primitive_runner.py", "run", "--platform", "docker",
                        "--entry", entry, "--scenario", "retry", f"--{option}-storage-retry",
                        "--image", "sha256:" + "1" * 64, "--colima-profile", "lab",
                        "--colima-home", str(root), "--report", str(root / "report"),
                        "--private", str(root / "private")]
                digests = {role: coverage.sha(role.encode()) for role in runner.ROLES}
                attempts = [{"passed": False}] + [{"passed": True}] * (len(plans) - 1)
                with (patch("sys.argv", argv), patch("sys.stdout"), patch("sys.stderr") as stderr,
                      patch.object(runner, "source_revision", return_value=("a" * 40, False)),
                      patch.object(runner, "source_manifest", return_value={}),
                      patch.object(runner, "Colima") as colima,
                      patch.object(runner, "allocate_guest_run", return_value="/guest"),
                      patch.object(runner, "preflight", return_value=digests) as preflight,
                      patch.object(runner, "stage_verified_guest",
                                   return_value=({"sha256": digests["application"]}, {})) as package,
                      patch.object(runner, "stage_image", return_value=digests) as binaries,
                      patch.object(runner, "Docker") as docker_lab,
                      patch.object(runner, "run_execution", side_effect=attempts) as run):
                    colima.return_value.docker.return_value = "unjoined-voter" if live else ""
                    self.assertEqual(runner.main(), 1)
                preflight.assert_called_once_with(colima.return_value, "sha256:" + "1" * 64, "a" * 40, {},
                                                  voter_slots=3, feature=feature, runtime=runtime,
                                                  guest_storage_retry=True, sql_child_reply=False,
                                                  event_append_reply=False)
                package.assert_called_once()
                binaries.assert_called_once()
                visited = plans[:1] if live else plans
                self.assertEqual([call.args[2] for call in run.call_args_list],
                                 [{**plan, "guest_storage_retry": runtime} for plan in visited])
                self.assertEqual([call.args[6] for call in docker_lab.call_args_list],
                                 [f"{plan['name']}-1" for plan in visited])
                self.assertEqual(colima.return_value.docker.call_args_list,
                                 [mock.call("ps", "-q", "--filter", f"label={docker.LABEL}")]
                                 * (1 if live else len(plans) - 1))
                if live:
                    self.assertIn("previous execution left guest containers running", str(stderr.write.call_args_list))

    def test_guest_storage_retry_refuses_mixed_plans_before_staging(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            report = root / "report"
            argv = ["primitive_runner.py", "run", "--platform", "docker", "--node-storage-retry",
                    "--entry", "javascript-cell-storage", "--entry", "javascript-sql-binding",
                    "--scenario", "retry", "--report", str(report), "--private", str(root / "private")]
            with (patch("sys.argv", argv), patch("sys.stderr") as stderr,
                  patch.object(runner, "Colima") as colima,
                  patch.object(runner, "stage_verified_guest") as package):
                self.assertEqual(runner.main(), 1)
            colima.assert_not_called()
            package.assert_not_called()
            self.assertFalse(report.exists())
            self.assertIn("exact SDK storage cell", str(stderr.write.call_args_list))

    def test_guest_sql_selects_one_exact_plan_without_acceptance(self):
        for runtime, feature in docker.GUEST_FEATURES.items():
            entry = f"{feature}-sql-binding"
            plans = runner.plan(self.inventory, [entry], ["retry"])
            allowed = next(plan for plan in plans if plan["name"] == f"{entry}-retry-umq1")
            for child_reply, case in ((False, runner.GUEST_SQL_PROBE), (True, runner.GUEST_SQL_CHILD_REPLY_PROBE)):
                with self.subTest(runtime=runtime, child_reply=child_reply):
                    probe = runner.guest_sql_probe(allowed, runtime, child_reply=child_reply)
                    self.assertTrue(probe["diagnostic"])
                    self.assertEqual(probe["case"], case)
                    self.assertEqual(runner.execution_slots(probe), (3, 3))
                    self.assertTrue(runner.voter_deployment(probe)["guest_sql_binding"])
                    for plan in plans:
                        if plan != allowed:
                            with self.assertRaisesRegex(lab.RunnerError, "exact unmanaged materialized Quorum"):
                                runner.guest_sql_probe(plan, runtime, child_reply=child_reply)

    def test_guest_sql_retry_selects_the_inventory_case_with_a_qualification_image(self):
        self.assert_guest_binding_retry_driver("sql", "sql-binding", runner.guest_sql_retry)

    def test_guest_named_retry_selects_the_inventory_case_with_a_qualification_image(self):
        self.assert_guest_binding_retry_driver("named", "named-cell-bindings", runner.guest_named_retry)

    def test_guest_queue_retry_selects_the_inventory_case_without_a_qualification_image(self):
        self.assert_guest_binding_retry_driver("queue", "queue", runner.guest_queue_retry, sql_child_reply=False)

    def assert_guest_binding_retry_driver(self, binding, entry_suffix, select, *, sql_child_reply=True):
        plan_key = f"guest_{binding}_retry"
        for runtime, feature in docker.GUEST_FEATURES.items():
            entry = f"{feature}-{entry_suffix}"
            plans = runner.plan(self.inventory, [entry], ["retry"])
            self.assertEqual(len(plans), 16)
            self.assertEqual(Counter(plan["deployment"]["minimum"] for plan in plans), {"quorum": 8, "s3": 8})
            for plan in plans:
                with self.subTest(runtime=runtime, plan=plan["name"]):
                    compiled = select(plan, runtime)
                    self.assertEqual(compiled, {**plan, plan_key: runtime})
                    deployment = runner.voter_deployment(compiled)
                    self.assertTrue(deployment[f"guest_{binding}_binding"])
                    self.assertEqual(deployment["target"], "queue" if binding == "queue" else "sql")
                    self.assertNotIn("diagnostic", compiled)
            with tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                report = root / "report"
                argv = ["primitive_runner.py", "run", "--platform", "docker", "--entry", entry,
                        "--scenario", "retry", f"--guest-{binding}-retry", runtime,
                        "--image", "sha256:" + "1" * 64, "--colima-profile", "lab", "--colima-home", str(root),
                        "--report", str(report), "--private", str(root / "private")]
                for profile in plans:
                    argv.extend(("--only", profile["name"]))
                digests = {role: coverage.sha(role.encode()) for role in runner.ROLES}
                with (patch("sys.argv", argv), patch("sys.stdout"),
                      patch.object(runner, "source_revision", return_value=("a" * 40, False)),
                      patch.object(runner, "source_manifest", return_value={}), patch.object(runner, "Colima") as colima,
                      patch.object(runner, "allocate_guest_run", return_value="/guest"),
                      patch.object(runner, "preflight", return_value=digests) as preflight,
                      patch.object(runner, "stage_verified_guest",
                                   return_value=({"sha256": digests["application"]}, {})) as package,
                      patch.object(runner, "stage_image", return_value=digests) as stage,
                      patch.object(runner, "Docker"), patch.object(runner, "run_execution", return_value={"passed": True}) as run):
                    colima.return_value.docker.return_value = ""
                    self.assertEqual(runner.main(), 0)
                preflight.assert_called_once_with(colima.return_value, "sha256:" + "1" * 64, "a" * 40, {},
                                                  voter_slots=3, feature=feature, runtime=runtime,
                                                  guest_storage_retry=True, sql_child_reply=sql_child_reply,
                                                  event_append_reply=False)
                package.assert_called_once()
                stage.assert_called_once()
                self.assertTrue(stage.call_args.kwargs["guest_storage_retry"])
                self.assertEqual(colima.return_value.docker.call_args_list,
                                 [mock.call("ps", "-q", "--filter", f"label={docker.LABEL}")] * (len(plans) - 1))
                self.assertEqual([call.args[2] for call in run.call_args_list],
                                 [{**plan, plan_key: runtime} for plan in plans])

    def test_guest_sql_retry_evidence_requires_independent_verification_and_joined_voters(self):
        self.assert_guest_binding_retry_evidence("javascript-sql-binding", runner.guest_sql_retry)

    def test_guest_named_retry_evidence_requires_independent_verification_and_joined_voters(self):
        self.assert_guest_binding_retry_evidence("javascript-named-cell-bindings", runner.guest_named_retry)

    def test_guest_queue_retry_evidence_requires_independent_verification_and_joined_voters(self):
        self.assert_guest_binding_retry_evidence("javascript-queue", runner.guest_queue_retry)

    def test_guest_queue_retry_refuses_other_queue_cells(self):
        plan = runner.plan(self.inventory, ["javascript-queue"], ["retry"])[0]
        cell, = plan["cells"]
        leader = runner.plan(self.inventory, ["javascript-queue"], ["leader"])[0]
        native = next(plan for plan in runner.plan(self.inventory, ["queue"], ["retry"])
                      if plan["cells"][0]["configuration"]["path"] == "sdk")
        for invalid, runtime in ((plan, "CPython"), (leader, "Node"), (native, "Node"),
                                 ({**plan, "cells": [cell, cell]}, "Node"),
                                 ({**plan, "case": "primitives_http_rpc_and_cross_cell_effects"}, "Node")):
            with self.subTest(name=invalid["name"], runtime=runtime):
                with self.assertRaisesRegex(lab.RunnerError, "guest Queue retry cell"):
                    runner.guest_queue_retry(invalid, runtime)

    def assert_guest_binding_retry_evidence(self, entry, select):
        plans = runner.plan(self.inventory, [entry], ["retry"])
        plan = next(plan for plan in plans if plan["name"].endswith("-umq1"))
        compiled = select(plan, "Node")
        digests = {role: coverage.sha(role.encode()) for role in runner.ROLES}
        processes = [{"id": str(slot) * 64, "voter_sha256": digests["voter"]} for slot in range(3)]
        slots = [{"slot": slot, "process": process["id"]} for slot, process in enumerate(processes)]
        joined = {slot: 0 for slot in range(3)}
        for checks, exits, passed in ((True, joined, True), (False, joined, False), (True, {**joined, 1: 137}, False)):
            with self.subTest(checks=checks, exits=exits), tempfile.TemporaryDirectory() as directory:
                platform = mock.Mock(name="docker")
                platform.name, platform.ident, platform.restarts = "docker", "guest-sql-1", {}
                platform.journal_path = None
                platform.secret_values.return_value = []
                platform.stop.return_value = exits
                platform.deploy.return_value = (processes, slots, {})
                platform.run_test.return_value = (b"evidence marker\n", b"", 0)
                with mock.patch.object(runner, "check_cells", return_value={"context": {"passed": checks}}):
                    attempt = runner.run_execution(platform, Path(directory), compiled, digests, "a" * 40, False, 30)
                self.assertEqual(attempt["argv"], ["binaries/javascript/test", plan["case"], "--exact",
                                                   "--test-threads=1", "--nocapture"])
                self.assertEqual(attempt["passed"], passed)
                self.assertEqual(attempt["evidence"], passed)
                self.assertFalse(attempt["diagnostic"])

    def test_guest_named_probe_selects_all_exact_retry_profiles_without_acceptance(self):
        for runtime, feature in docker.GUEST_FEATURES.items():
            entry = f"{feature}-named-cell-bindings"
            plans = runner.plan(self.inventory, [entry], ["retry"])
            expected = set(product(("managed", "unmanaged"), ("materialized", "extents"), ("quorum", "s3"), (1, 2)))
            selected = set()
            for plan in plans:
                with self.subTest(runtime=runtime, name=plan["name"]):
                    probe = runner.guest_named_probe(plan, runtime)
                    self.assertTrue(probe["diagnostic"])
                    self.assertEqual(probe["case"], runner.GUEST_NAMED_PROBE)
                    self.assertEqual(probe["cells"], plan["cells"])
                    self.assertEqual(runner.execution_slots(probe), (3, 3))
                    deployment = runner.voter_deployment(probe)
                    self.assertTrue(deployment["guest_named_binding"])
                    self.assertNotIn("guest_named_binding", runner.voter_deployment(plan))
                    self.assertEqual({key: deployment[key] for key in runner.SHARED}, plan["deployment"])
                    selected.add(tuple(deployment[key] for key in ("namespace", "image", "minimum", "occupancy")))
            self.assertEqual(len(plans), len(expected))
            self.assertEqual(selected, expected)
            plan = plans[0]
            cell, = plan["cells"]
            wrong_path = {**cell, "configuration": {**cell["configuration"], "path": "axum"}}
            wrong_minimum = "quorum" if plan["deployment"]["minimum"] == "s3" else "s3"
            wrong_profile = {**cell, "configuration": {**cell["configuration"], "minimum": wrong_minimum}}
            for invalid in ({**plan, "scenario": "shutdown"}, {**plan, "entry": f"{feature}-sql-binding"},
                            {**plan, "cells": [cell, cell]}, {**plan, "cells": [wrong_path]},
                            {**plan, "cells": [wrong_profile]}):
                with self.assertRaisesRegex(lab.RunnerError, "exact SDK named-cell retry cell"):
                    runner.guest_named_probe(invalid, runtime)
            wrong_runtime = "Node" if runtime == "CPython" else "CPython"
            with self.assertRaisesRegex(lab.RunnerError, "exact SDK named-cell retry cell"):
                runner.guest_named_probe(plan, wrong_runtime)

    def test_guest_binding_diagnostics_require_their_own_marker_and_joined_voters(self):
        plans = runner.plan(self.inventory, ["javascript-sql-binding"], ["retry"])
        plan = next(plan for plan in plans if plan["name"].endswith("-umq1"))
        sql = runner.guest_sql_probe(plan, "Node", child_reply=True)
        plans = runner.plan(self.inventory, ["javascript-named-cell-bindings"], ["retry"])
        named = runner.guest_named_probe(plans[0], "Node")
        digests = {role: coverage.sha(role.encode()) for role in runner.ROLES}
        processes = [{"id": str(slot) * 64, "voter_sha256": digests["voter"]} for slot in range(3)]
        slots = [{"slot": slot, "process": process["id"]} for slot, process in enumerate(processes)]
        platform = mock.Mock(name="docker")
        platform.name, platform.ident, platform.restarts, platform.journal_path = "docker", "guest-sql-1", {}, None
        platform.deploy.return_value = (processes, slots, {})
        platform.secret_values.return_value = []
        joined = {slot: 0 for slot in range(3)}
        outer_reply_marker = runner.PROBE_COMPLETION[runner.GUEST_SQL_PROBE]
        for probe in (sql, named):
            case = probe["case"]
            output = (f"running 1 test\ntest {case} ... ok\n"
                      "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;\n")
            marker = runner.PROBE_COMPLETION[case]
            for observed, exits, passed in ((marker, joined, True), (outer_reply_marker, joined, False),
                                            (marker, {**joined, 1: 137}, False)):
                with self.subTest(case=case, observed=observed, exits=exits), tempfile.TemporaryDirectory() as directory:
                    platform.run_test.return_value = (output.encode(), observed.encode(), 0)
                    platform.stop.return_value = exits
                    attempt = runner.run_execution(platform, Path(directory), probe, digests, "a" * 40, False, 30)
                    self.assertEqual(attempt["passed"], passed)
                    self.assertFalse(attempt["evidence"])
                    self.assertEqual(attempt["argv"],
                                     ["binaries/javascript/test", case, "--exact", "--test-threads=1", "--nocapture"])

    def test_guest_storage_retry_selects_compiled_test_binaries(self):
        for runtime, feature in docker.GUEST_FEATURES.items():
            with self.subTest(runtime=runtime):
                root = docker.PYTHON_BIN if runtime == "CPython" else "/usr/local/bin"
                diagnostic_root, diagnostic = docker.image_binaries(feature, runtime)
                compiled_root, compiled = docker.image_binaries(feature, runtime, guest_storage_retry=True)
                self.assertEqual((diagnostic_root, compiled_root), (root, root))
                self.assertEqual(diagnostic["test"], "primitive_node_storage_test")
                self.assertEqual(compiled, {**diagnostic, "test": runner.TEST})

    def test_hybrid_language_executions_use_their_own_feature_and_driver_path(self):
        expected_by_entry = {"alarms-cron": 160, "cell-storage": 160, "filesystem": 192, "http-rpc": 80, "kv-binding": 80, "named-cell-bindings": 112,
                             "queue": 128, "sql-binding": 128, "websocket": 80}
        for language in ("javascript", "python"):
            entries = [f"{language}-{entry}" for entry in expected_by_entry]
            executions = runner.plan(self.inventory, entries=entries)
            self.assertEqual(len(executions), 1120)
            counts = dict.fromkeys(expected_by_entry, 0)
            for execution in executions:
                self.assertEqual(execution["deployment"]["feature"], language)
                self.assertEqual(execution["deployment"]["backend"], "cell-group-raft")
                self.assertEqual(len(execution["cells"]), 1)
                self.assertEqual(execution["cells"][0]["configuration"]["path"], "sdk")
                base = execution["entry"].removeprefix(f"{language}-")
                counts[base] += 1
                allowed = set(coverage.LANGUAGE_SCENARIOS[base])
                allowed.update(key for key, (_, _, targets) in coverage.SCOPED_SCENARIOS.items() if base in targets)
                self.assertIn(execution["scenario"], allowed)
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

    def test_queue_retry_opens_physical_controls_and_operator_access(self):
        executions = runner.plan(self.inventory, ["queue"], ["retry"])
        self.assertEqual(len(executions), 16)
        for execution in executions:
            deployment = runner.voter_deployment(execution)
            self.assertEqual(deployment["target"], "queue")
            self.assertTrue(deployment["physical_controls"])
            self.assertTrue(deployment["operator_credentials"])
            self.assertNotIn("clock_control", deployment)

    def test_activity_and_case5_retry_deploy_the_events_target(self):
        for entry, redeploys, operator in (("outbox-inbox", False, False), ("event-stream", True, False),
                                           ("event-catalog", False, True), ("cell-event-log", False, False),
                                           ("cell-kv-sql", False, False), ("cell-storage", False, False),
                                           ("cell-queue", False, False)):
            self.assertIn(entry, runner.RETRY_ENTRIES)
            executions = runner.plan(self.inventory, [entry], ["retry"])
            self.assertEqual(len(executions), 16)
            if entry in {"cell-event-log", "cell-kv-sql", "cell-storage"}:
                self.assertEqual(sum(len(item["cells"]) for item in executions), 48)
                case = ("primitives_event_stream_outbox_inbox_replay" if entry == "cell-event-log"
                        else "primitives_storage_sql_kv_atomicity")
                self.assertTrue(all(item["case"] == case for item in executions))
            for execution in executions:
                deployment = runner.voter_deployment(execution)
                with self.subTest(entry):
                    self.assertEqual(deployment["target"], "events")
                    self.assertEqual(deployment.get("physical_controls", False), redeploys)
                    self.assertEqual(deployment.get("operator_credentials", False), operator)

    def test_identified_kv_retry_has_two_stateless_paths(self):
        executions = runner.plan(self.inventory, ["kv-stateless-identity"], ["retry"])
        self.assertEqual(len(executions), 16)
        for execution in executions:
            self.assertEqual(runner.voter_deployment(execution)["target"], "kv")
            self.assertEqual([cell["configuration"]["path"] for cell in execution["cells"]],
                             ["native", "axum"])

    def test_identified_kv_managed_leader_has_two_stateless_paths_and_a_standby(self):
        managed = runner.plan(self.inventory, ["kv-stateless-identity"], ["leader"], ["managed"])
        self.assertEqual(len(managed), 8)
        for execution in managed:
            self.assertEqual(execution["case"], "primitives_leader_loss_quorum_refusal_and_restart")
            self.assertEqual(runner.execution_slots(execution), (4, 3))
            self.assertEqual([cell["configuration"]["path"] for cell in execution["cells"]],
                             ["native", "axum"])
        unmanaged = runner.plan(self.inventory, ["kv-stateless-identity"], ["leader"], ["unmanaged"])
        with self.assertRaisesRegex(runner.RunnerError, "still needs a fault driver"):
            runner.execution_slots(unmanaged[0])

    def test_cell_queue_uses_owning_cell_with_independent_public_callers(self):
        executions = runner.plan(self.inventory, ["cell-queue"])
        self.assertEqual((len(executions), sum(len(e["cells"]) for e in executions)), (204, 588))
        for execution in executions:
            if execution["scenario"] not in {"leader", "retry", "clock", "bounds"} | runner.QUEUE_LIFECYCLE:
                continue
            config = runner.voter_deployment(execution)
            self.assertEqual(config["target"], "events")
            self.assertFalse(config.get("operator_credentials", False))
            self.assertEqual({c["configuration"]["path"] for c in execution["cells"]}, {"sdk", "native", "axum"})
            self.assertEqual(config.get("static_repair", False),
                             execution["scenario"] == "leader" and config["namespace"] == "unmanaged")
            self.assertEqual(config.get("physical_controls", False), execution["scenario"] in runner.QUEUE_LIFECYCLE)
            slots = {"movement": 4, "leader": 4, "disaster": 6}.get(execution["scenario"], 3)
            self.assertEqual(runner.execution_slots(execution), (slots, 3))
            self.assertEqual(config.get("queue_disaster", False), execution["scenario"] == "disaster")
            self.assertEqual(config.get("queue_movement", False), execution["scenario"] == "movement")

    def test_cell_queue_compatibility_separates_native_and_guest_builds(self):
        plans = runner.plan(self.inventory, ["cell-queue"], ["compatibility"])
        self.assertEqual(len(plans), 12)
        for plan in plans:
            deployment = plan["deployment"]
            slots = 3 if deployment["backend"] == "cell-group-raft" else 1
            self.assertEqual(runner.execution_slots(plan), (slots, slots))
            if deployment["feature"] in {"python", "javascript"}:
                self.assertEqual(slots, 1)
                self.assertFalse(runner.queue_compatibility(
                    {**plan, "deployment": {**deployment, "backend": "cell-group-raft"}}))

    def test_cell_queue_guest_package_matches_exact_handler(self):
        for feature, sources in coverage.CELL_QUEUE_APPS.items():
            files = {name: (coverage.ROOT / path).read_bytes() for name, path in sources.items()}
            manifest = {path: coverage.sha(files[name]) for name, path in sources.items()}
            package = coverage.pack_storage(files, list(sources), feature)
            coverage.verify_cell_queue_app(package, manifest, feature)
            for name, path in sources.items():
                modified = {**manifest, path: coverage.sha(files[name] + b" ")}
                with self.assertRaisesRegex(coverage.CoverageError, "handler differs"):
                    coverage.verify_cell_queue_app(package, modified, feature)

    def test_queue_managed_leader_has_a_standby_and_operator_access(self):
        managed = runner.plan(self.inventory, ["queue"], ["leader"], ["managed"])
        self.assertEqual(len(managed), 8)
        for execution in managed:
            self.assertEqual(execution["case"], "primitives_leader_loss_quorum_refusal_and_restart")
            self.assertEqual(runner.execution_slots(execution), (4, 3))
            self.assertEqual([cell["configuration"]["path"] for cell in execution["cells"]],
                             ["sdk", "native", "axum"])
            deployment = runner.voter_deployment(execution)
            self.assertEqual(deployment["target"], "queue")
            self.assertTrue(deployment["operator_credentials"])
        unmanaged = runner.plan(self.inventory, ["queue"], ["leader"], ["unmanaged"])
        with self.assertRaisesRegex(runner.RunnerError, "still needs a fault driver"):
            runner.execution_slots(unmanaged[0])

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

    def test_signed_kv_retry_starts_three_voters_and_selects_case_26(self):
        plan = runner.plan(self.inventory, ["kv-operator-revisions"], ["retry"])[0]
        platform = mock.Mock(name="docker")
        platform.name = "docker"
        platform.ident = f"{plan['name']}-1"
        platform.restarts = {}
        platform.journal_path = None
        platform.secret_values.return_value = []
        platform.stop.return_value = {slot: 0 for slot in range(3)}
        platform.deploy.return_value = ([], [], {})
        platform.run_test.return_value = (b"", b"", 1)
        binaries = {role: coverage.sha(role.encode()) for role in runner.ROLES}
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory)
            (report / "executions" / platform.ident).mkdir(parents=True)
            with mock.patch.object(runner, "write_plan", return_value=(None, [])):
                attempt = runner.run_execution(platform, report, plan, binaries, "a" * 40, False, 30)
            platform.deploy.assert_called_once_with(3, binaries["voter"], platform.ident)
            platform.run_test.assert_called_once_with(
                report, platform.ident,
                ["binaries/native/test", "primitives_sql_sessions_kv_ttl_and_revision_conditions",
                 "--exact", "--test-threads=1", "--nocapture"], 30,
            )
            self.assertEqual(attempt["exit_code"], 1)
            self.assertFalse(attempt["evidence"])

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
            self.assertEqual(config.get("target"), "kv" if entry == "kv-binding" else "sql")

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
            coverage.exact_test(f"{output}cellule_primitive_evidence {json.dumps(marker)}\n", probe["case"], None)

    def test_kv_lease_expiry_probe_uses_a_separate_clock_deployment(self):
        execution = runner.plan(self.inventory, ["kv-binding"], ["clock"])[0]
        probe = runner.kv_lease_expiry_probe(execution)
        self.assertEqual(probe["case"], runner.KV_LEASE_EXPIRY_PROBE)
        self.assertTrue(probe["diagnostic"])
        self.assertTrue(probe["deployment"]["lease_expiry_probe"])
        self.assertTrue(runner.voter_deployment(probe)["clock_control"])
        self.assertNotIn("lease_expiry_probe", execution["deployment"])
        self.assertEqual(runner.execution_slots(probe), (3, 3))
        with self.assertRaisesRegex(lab.RunnerError, "needs a KV clock deployment"):
            runner.kv_lease_expiry_probe(runner.plan(self.inventory, ["kv-binding"], ["retry"])[0])

    def test_binding_capacity_is_opt_in_and_has_only_three_owned_voters(self):
        executions = runner.plan(self.inventory, ["sql-binding"], ["leader"], ["managed"])
        selected = next(plan for plan in executions if plan["name"].endswith("-mmq2"))
        probe = runner.binding_capacity_probe(selected)
        self.assertEqual(probe["case"], runner.BINDING_CAPACITY_PROBE)
        self.assertTrue(probe["diagnostic"])
        self.assertEqual(probe["cells"], selected["cells"])
        self.assertEqual(runner.execution_slots(probe), (3, 3))
        self.assertEqual(runner.execution_slots(selected), (4, 3))
        paths = dict.fromkeys(("token", "version_key", "ca", "certificate", "key"), "/fixture")
        deployment = runner.voter_deployment(probe)
        self.assertTrue(deployment["physical_controls"])
        self.assertTrue(lab.slot_configuration(0, "managed", deployment, paths, {}, "ingress", None, [])["binding_capacity"])
        ordinary = runner.voter_deployment(selected)
        self.assertNotIn("binding_capacity", lab.slot_configuration(0, "managed", ordinary, paths, {}, "ingress", None, []))
        for profile in executions:
            with self.subTest(profile=profile["name"]):
                if profile["deployment"]["occupancy"] == 2:
                    candidate = runner.binding_capacity_probe(profile)
                    self.assertEqual(candidate["deployment"], profile["deployment"])
                    self.assertEqual(runner.execution_slots(candidate), (3, 3))
                else:
                    with self.assertRaisesRegex(lab.RunnerError, "requires managed native"):
                        runner.binding_capacity_probe(profile)

    def test_forwarded_binding_capacity_selectors_enable_docker_extent_s3_controls(self):
        cases = {
            "binding-capacity-forwarded-source": "primitive_binding_capacity_forwarded_source_probe",
            "binding-capacity-forwarded-target": "primitive_binding_capacity_forwarded_target_probe",
        }
        plans = runner.plan(self.inventory, ["sql-binding"], ["leader"], ["managed"])
        selected = next(plan for plan in plans if plan["name"] == "sql-binding-leader-mes2")
        paths = dict.fromkeys(("token", "version_key", "ca", "certificate", "key"), "/fixture")
        ordinary = runner.voter_deployment(selected)
        same_group = runner.voter_deployment(runner.binding_capacity_probe(selected))
        for deployment in (ordinary, same_group):
            self.assertNotIn("binding_capacity_forwarded",
                             lab.slot_configuration(0, "managed", deployment, paths, {}, "ingress", None, []))
        for option, case in cases.items():
            with self.subTest(option=option), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                argv = ["primitive_runner.py", "run", "--platform", "docker", "--entry", "sql-binding",
                        "--scenario", "leader", "--only", selected["name"], "--probe", option,
                        "--report", str(root / "report"), "--private", str(root / "private"),
                        "--image", "fixture", "--colima-profile", "fixture", "--colima-home", str(root)]
                digests = dict.fromkeys(runner.ROLES, "a" * 64)
                with (patch("sys.argv", argv), patch("sys.stdout"),
                      patch.object(runner, "source_revision", return_value=("a" * 40, False)),
                      patch.object(runner, "source_manifest", return_value={}),
                      patch.object(runner, "Colima"),
                      patch.object(runner, "allocate_guest_run", return_value="/guest"),
                      patch.object(runner, "preflight", return_value=digests) as preflight,
                      patch.object(runner, "stage_image", return_value=digests),
                      patch.object(runner, "Docker") as docker_platform,
                      patch.object(runner, "run_execution", return_value={"passed": True}) as run):
                    self.assertEqual(runner.main(), 0)
                plan = run.call_args.args[2]
                self.assertEqual(plan, {**selected, "case": case, "diagnostic": True})
                self.assertEqual(runner.execution_slots(plan), (3, 3))
                self.assertEqual(preflight.call_args.kwargs["voter_slots"], 3)
                deployment = docker_platform.call_args.args[5]
                self.assertTrue(deployment["physical_controls"])
                self.assertEqual((deployment["image"], deployment["minimum"]), ("extents", "s3"))
                config = lab.slot_configuration(0, "managed", deployment, paths, {}, "ingress", None, [])
                self.assertTrue(config["binding_capacity"])
                self.assertTrue(config["binding_capacity_forwarded"])

    def test_forwarded_binding_capacity_requires_the_selected_kill_and_joined_survivors(self):
        plans = runner.plan(self.inventory, ["sql-binding"], ["leader"], ["managed"])
        selected = next(plan for plan in plans if plan["name"] == "sql-binding-leader-mmq2")
        for cut, killed, platform_name, kill_exit in (
                ("source", 2, "development", -signal.SIGKILL),
                ("target", 1, "development", -signal.SIGKILL),
                ("source", 2, "docker", 128 + signal.SIGKILL),
                ("target", 1, "docker", 128 + signal.SIGKILL)):
            plan = runner.binding_capacity_probe(selected, f"binding-capacity-forwarded-{cut}")
            case = plan["case"]
            marker = runner.PROBE_COMPLETION[case]
            platform = mock.Mock(name=platform_name)
            platform.name, platform.ident = platform_name, "capacity-1"
            platform.restarts, platform.journal_path = {}, None
            platform.deploy.return_value = ([], [], {})
            platform.secret_values.return_value = []
            expected = {slot: kill_exit if slot == killed else 0 for slot in range(3)}
            other_kill = {slot: kill_exit if slot == 3 - killed else 0 for slot in range(3)}
            for exits, passed in ((expected, True), (other_kill, False), ({**expected, 0: 1}, False)):
                with self.subTest(cut=cut, platform=platform_name, exits=exits), tempfile.TemporaryDirectory() as directory:
                    report = Path(directory)
                    (report / "executions" / platform.ident).mkdir(parents=True)
                    output = (f"running 1 test\ntest {case} ... ok\n\nsuccesses:\n\n"
                              f"---- {case} stdout ----\n{marker}\n\nsuccesses:\n    {case}\n\n"
                              "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 123 filtered out;\n")
                    platform.run_test.return_value = (output.encode(), b"", 0)
                    platform.stop.return_value = exits
                    with mock.patch.object(runner, "write_plan", return_value=(None, ["cell.json"])):
                        attempt = runner.run_execution(platform, report, plan, {"voter": "test"}, "a" * 40, False, 30)
                    self.assertEqual(attempt["passed"], passed)
                    self.assertFalse(attempt["evidence"])
                    self.assertEqual(attempt["argv"],
                                     ["binaries/native/test", case, "--exact", "--test-threads=1", "--show-output"])
                    if not passed:
                        self.assertIn(f"SIGKILL of slot {killed} and clean survivor exits", attempt["error"])

    def test_binding_capacity_requires_captured_stdout_after_the_exact_test(self):
        execution = next(plan for plan in runner.plan(self.inventory, ["sql-binding"], ["leader"], ["managed"])
                         if plan["name"].endswith("-mmq2"))
        probe = runner.binding_capacity_probe(execution)
        case = probe["case"]
        marker = runner.PROBE_COMPLETION[case]
        platform = mock.Mock(name="development")
        platform.name, platform.ident, platform.restarts, platform.journal_path = "development", "capacity-1", {}, None
        platform.deploy.return_value = ([], [], {})
        platform.stop.return_value = {0: 0, 1: 0, 2: -9}
        platform.secret_values.return_value = []
        for selected, stdout, stderr, passed in ((case, marker, "", True), (case, "", marker, False),
                                                 ("otro", marker, "", False)):
            with self.subTest(selected=selected, stdout=stdout), tempfile.TemporaryDirectory() as directory:
                report = Path(directory)
                (report / "executions" / platform.ident).mkdir(parents=True)
                output = (f"running 1 test\ntest {selected} ... ok\n\nsuccesses:\n\n"
                          f"---- {selected} stdout ----\n{stdout}\n\nsuccesses:\n    {selected}\n\n"
                          "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;\n")
                platform.run_test.return_value = (output.encode(), stderr.encode(), 0)
                with mock.patch.object(runner, "write_plan", return_value=(None, ["cell.json"])):
                    attempt = runner.run_execution(platform, report, probe, {"voter": "test"}, "a" * 40, False, 30)
                self.assertEqual(attempt["passed"], passed)
                self.assertFalse(attempt["evidence"])
                self.assertEqual(attempt["argv"], ["binaries/native/test", case, "--exact", "--test-threads=1", "--show-output"])

    def test_sql_diagnostics_select_only_their_owned_fault_steps(self):
        executions = runner.plan(self.inventory, ["sql-binding"], ["leader"])
        managed = next(plan for plan in executions if plan["deployment"]["namespace"] == "managed")
        unmanaged = next(plan for plan in executions if plan["deployment"]["namespace"] == "unmanaged")
        self.assertEqual(runner.execution_slots(managed), (4, 3))
        with self.assertRaisesRegex(lab.RunnerError, "needs a fault driver"):
            runner.execution_slots(unmanaged)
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


    def test_clock_case_plans_all_five_timer_families_and_their_public_paths(self):
        executions = runner.plan(runner.load_inventory(), scenarios=["clock"])
        self.assertEqual(len(executions), 80)
        self.assertEqual({e["entry"] for e in executions}, {"alarms-cron", "kv-binding", "queue", "cell-queue", "workflow"})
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
        replay_symbol = "cellule::sdk::sql::Database::batch"
        records = []
        for number, symbol in enumerate(entry["symbols"]):
            row = dict(outcome)
            if symbol in entry["refusals"]:
                row.update(outcome="refused", error_code=entry["refusals"][symbol])
            elif symbol == replay_symbol:
                row["outcome"] = "committed"
            identity = f"op/{symbol}" if symbol == replay_symbol else f"op-{number}"
            records.append({"symbol": symbol, "identity": identity, "expected": row, "observed": row,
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
        output.write_text(f"running 1 test\ncellule_primitive_evidence {json.dumps(marker)}\n")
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

    def test_retained_capacity_uses_fresh_ids_and_replays_only_the_same_boot(self):
        operator = lab.Operator(self.execute, self.put, "http://admin", "t" * 64)
        capacity = MagicMock(side_effect=["first.json", "retained.json"])
        operator.admit(1, "b" * 32, capacity)
        self.failures["nodes qualify"] = 1
        with patch.object(lab.time, "sleep"):
            operator.admit(1, "b" * 32, capacity, retained_boot=True)
        commands = [argv for argv, _ in self.calls if argv[2] == "nodes"]
        self.assertEqual([argv[3] for argv in commands], ["qualify", "activate", "qualify", "qualify", "activate"])
        self.assertEqual(commands[2], commands[3])
        self.assertEqual(len({argv[argv.index("--operation-id") + 1] for argv in commands}), 4)
        self.assertEqual([argv[argv.index("--attestation") + 1] for argv in commands],
                         ["first.json"] * 2 + ["retained.json"] * 3)
        self.assertEqual(capacity.call_args_list, [mock.call(1, 10), mock.call(1, 12)])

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
            self.assertEqual(environment, {"CELLULE_ADMIN_TOKEN": "t" * 64})
            self.assertTrue(argv[:2] == ["raft", "fleet"] and "--json" in argv and "--admin-url" in argv)


class FaultControlTests(unittest.TestCase):
    def test_only_unmanaged_events_start_all_voters_before_waiting(self):
        for mode, target in (("unmanaged", "events"), ("managed", "events"), ("unmanaged", "sql")):
            with self.subTest(mode=mode, target=target), tempfile.TemporaryDirectory() as directory:
                platform = lab.Development(Path(directory) / "private", {}, None, mode, {"target": target})
                platform.voters = [{"slot": i, "admin": 8000 + i, "identity": {"node": str(i)}}
                                   for i in range(3)]
                calls = []

                def poll(voter, ready, restart_exits):
                    calls.append(("ready" if ready else "boot", voter["slot"]))
                    if ready and voter["slot"] == 2:
                        raise lab.RunnerError("last voter not ready")
                    return True

                with patch.object(platform, "start_rustfs"), patch.object(platform, "configure"), \
                        patch.object(platform, "provision"), patch.object(lab, "Operator") as operator, \
                        patch.object(platform, "start", side_effect=lambda v: calls.append(("start", v["slot"]))), \
                        patch.object(platform, "poll_voter", side_effect=poll), \
                        self.assertRaisesRegex(lab.RunnerError, "last voter not ready"):
                    platform.deploy(3, "a" * 64, "test")
                steps = ("start",) if (mode, target) == ("unmanaged", "events") else ("start", "boot")
                self.assertEqual(calls, [(step, i) for i in range(3) for step in steps]
                                 + [("ready", i) for i in range(3)])
                self.assertEqual(operator.return_value.provision.called, mode == "managed")

    def test_events_observation_precedes_public_readiness(self):
        with tempfile.TemporaryDirectory() as directory:
            platform = lab.Development(Path(directory) / "private", {}, None, "managed", {"target": "events"})
            voter = {"slot": 0, "ingress": 9000, "public": 8000, "process": SimpleNamespace(poll=lambda: None)}
            with patch.object(lab, "request", return_value=(503, None)) as request:
                self.assertTrue(platform.poll_voter(voter, ready=False, restart_exits=False))
                self.assertEqual(request.call_count, 1)
            for response in ((503, None), (None, None), (200, {"ok": False}), (200, {"ok": 1}), (200, {"ok": True})):
                with self.subTest(response=response), patch.object(lab, "request", side_effect=[(200, {}), response]) as request:
                    ready = platform.poll_voter(voter, ready=True, restart_exits=False)
                    self.assertEqual(ready, response[1] is not None and response[1]["ok"] is True)
                    self.assertEqual([call.args[0] for call in request.call_args_list],
                                     ["http://127.0.0.1:9000/observe", "http://127.0.0.1:8000/.well-known/cellule/health"])

    def test_events_standby_grants_each_boot_before_activation(self):
        with tempfile.TemporaryDirectory() as directory:
            platform = lab.Development(Path(directory) / "private", {}, None, "managed", {"target": "events"})
            platform.voters = [{"slot": slot, "ingress": 9000 + slot} for slot in range(3)]
            voter = {"slot": 3, "ingress": 9003, "public": 8003, "started_ns": 1,
                     "process": SimpleNamespace(poll=lambda: None)}
            grants = [(200, {"granted": True})] * 3
            with patch.object(lab, "request", side_effect=[
                    (None, None), (503, None), *grants, (200, {}), (200, {"ok": True}),
                    (503, None), (200, {"granted": False})]) as send:
                self.assertFalse(platform.poll_voter(voter, True, False))
                self.assertFalse(platform.poll_voter(voter, True, False))
                self.assertTrue(platform.poll_voter(voter, True, False))
                self.assertEqual([c.args[0] for c in send.call_args_list[2:5]],
                                 [f"http://127.0.0.1:{port}/fixture/standby-origin" for port in range(9000, 9003)])
                voter["started_ns"] = 2
                with self.assertRaisesRegex(lab.RunnerError, "refused the standby"):
                    platform.poll_voter(voter, False, False)

    def test_docker_events_standby_still_requires_public_readiness_after_grants(self):
        with tempfile.TemporaryDirectory() as directory:
            guest = MagicMock()
            guest.run.return_value = '{"granted":true}'
            platform = docker.Docker(guest, "sha256:" + "1" * 64, "/guest", Path(directory) / "p", "managed",
                                     {"target": "events"}, "cell-queue-leader-mmq1-1")
            platform.prefix = "10.231.7"
            voter = {"slot": 3}
            with patch.object(platform, "wait") as wait:
                platform.wait_standby(voter, True)
                self.assertEqual([call.kwargs["ready"] for call in wait.call_args_list], [False, True])
                self.assertEqual(guest.run.call_count, 3)
                for slot, call in enumerate(guest.run.call_args_list):
                    self.assertIn(platform.address(slot, "ingress") + "/fixture/standby-origin", call.args[0])
                guest.run.return_value = '{"granted":false}'
                with self.assertRaisesRegex(lab.RunnerError, "refused the standby"):
                    platform.wait_standby(voter, False)

    def test_events_recheck_the_whole_cohort_and_stop_at_the_original_deadline(self):
        with tempfile.TemporaryDirectory() as directory:
            platform = lab.Development(Path(directory) / "private", {}, None, "unmanaged", {"target": "events"})
            voters = [{"slot": i, "process": SimpleNamespace(poll=lambda: None)} for i in range(3)]
            with patch.object(lab.time, "sleep"), patch.object(lab.time, "monotonic", side_effect=[1, 2]), \
                    patch.object(platform, "poll_voter", side_effect=[False, True, False, True, True, False]) as poll:
                with self.assertRaisesRegex(lab.RunnerError, r"did not become ready: \[2\]"):
                    platform.wait_events(voters, deadline=2)
            self.assertEqual([call.args[0]["slot"] for call in poll.call_args_list], [0, 1, 2, 0, 1, 2])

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
        self.assertEqual(control.request_fields(encoded({
            **request, "action": "clock-offset-voters", "offset_ms": -5300,
        }), 1), ("clock-offset-voters", 2, "b" * 64, -5300))
        with self.assertRaisesRegex(ValueError, "Invalid or out-of-order"):
            control.request_fields(encoded(request), 1)
        with self.assertRaisesRegex(ValueError, "Invalid or out-of-order"):
            control.request_fields(encoded({**request, "action": "pause", "offset_ms": 0}), 1)
        for offset in (True, None, "1", 1.5, -86_400_001, 86_400_001):
            with self.subTest(offset=offset), self.assertRaisesRegex(ValueError, "within one day"):
                control.request_fields(encoded({**request, "offset_ms": offset}), 1)

    def test_only_a_redeploy_selects_a_known_deployment(self):
        request = {"sequence": 1, "action": "redeploy", "slot": 0, "process": "c" * 64}
        encoded = lambda value: json.dumps(value).encode()
        self.assertEqual(control.request_fields(encoded({**request, "selection": "successor"}), 1),
                         ("redeploy", 0, "c" * 64, None, "successor"))
        for selection in ("initial", None, ["successor"]):
            with self.subTest(selection=selection), self.assertRaisesRegex(ValueError, "Unknown deployment"):
                control.request_fields(encoded({**request, "selection": selection}), 1)
        with self.assertRaisesRegex(ValueError, "Invalid or out-of-order"):
            control.request_fields(encoded(request), 1)
        with self.assertRaisesRegex(ValueError, "Invalid or out-of-order"):
            control.request_fields(encoded({**request, "action": "stop", "selection": "successor"}), 1)

    def test_development_redeploy_stops_every_voter_before_any_starts(self):
        events = []

        class Child:
            def __init__(self, slot):
                self.slot, self.code = slot, None

            def poll(self):
                return self.code

            def send_signal(self, number):
                events.append(("signal", self.slot, number))
                self.code = 0

            def wait(self, timeout):
                return self.code

        with tempfile.TemporaryDirectory() as directory:
            platform = lab.Development(Path(directory) / "private", {}, None, "managed", {"target": "events"})
            voters = []
            for slot in range(3):
                config = platform.private / f"slot-{slot}.json"
                lab.write_json(config, {"slot": slot, "target": "events"})
                voters.append({"slot": slot, "plan": {"id": f"{slot}" * 64}, "config": config,
                               "process": Child(slot)})
            platform.voters = voters
            def started(voter):
                selection = json.loads(voter["config"].read_text())["selection"]
                events.append(("start", voter["slot"], selection))
                voter["process"] = Child(voter["slot"])

            def waited(voter, deadline, ready, restart_exits):
                events.append(("wait", voter["slot"], ready, restart_exits))
            with patch.object(platform, "start", side_effect=started), \
                    patch.object(platform, "wait", side_effect=waited):
                with self.assertRaisesRegex(lab.RunnerError, "slot 0 of an events deployment"):
                    platform.control_voter("redeploy", 1, "1" * 64, None, "successor")
                with self.assertRaisesRegex(lab.RunnerError, "Only a redeploy selects"):
                    platform.control_voter("stop", 0, "0" * 64, None, "successor")
                self.assertEqual(events, [])
                result = platform.control_voter("redeploy", 0, "0" * 64, None, "successor")
        stops = [("signal", slot, signal.SIGTERM) for slot in range(3)]
        starts = [("start", slot, "successor") for slot in range(3)]
        waits = [("wait", slot, True, False) for slot in range(3)]
        self.assertEqual(events, stops + starts + waits)
        self.assertEqual(result["process"], "0" * 64)
        timing = result["redeploy"]
        self.assertEqual(timing["selection"], "successor")
        self.assertLessEqual(timing["stopped_ns"], timing["started_ns"])
        self.assertLessEqual(timing["started_ns"], timing["ready_ns"])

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


class QueueDisasterTests(unittest.TestCase):
    def setUp(self):
        # Exercise the launch boundary without creating keys or Docker objects.
        self.voters = [{
            "slot": i, "container": f"owner-{i}", "disk": f"/root/{i}",
            "identity": {key: f"{key}-{i}" for key in ("node", "disk", "process")},
        } for i in range(6)]
        self.driver = disaster.Recovery.__new__(disaster.Recovery)
        self.driver.public = [7] * 32
        self.driver.managed = False
        self.driver.launcher = MagicMock()
        self.driver.owner = SimpleNamespace(voters=self.voters, lab=MagicMock(), ident="fixture")

    def test_disjoint_original_and_recovery_cohorts(self):
        roster = [v["identity"] for v in self.voters]
        for slot in range(6):
            config = {}
            self.driver.configure(config, slot, self.voters)
            self.assertEqual(config["slot"], slot % 3)
            self.assertEqual(config["voters"], roster[:3] if slot < 3 else roster[3:])
            self.assertEqual(config["queue_disaster"]["replacement"], slot >= 3)
            self.assertEqual(config["queue_disaster"]["targets"], [v["node"] for v in roster[3:]])
        for key in ("node", "disk", "process"):
            with self.subTest(key), patch.dict(roster[4], {key: roster[1][key]}):
                with self.assertRaisesRegex(lab.RunnerError, "distinct voter"):
                    self.driver.configure({}, 4, self.voters)

    def test_incomplete_fence_never_erases_or_signs(self):
        self.driver.owner.lab.run.return_value = json.dumps([{"digest": str(i)} for i in range(3)])
        self.driver.launcher.revoke.return_value = [("owner-0", "disk-0"), ("owner-1", "disk-1"),
                                                     ("owner-4", "disk-4")]
        with self.assertRaisesRegex(lab.RunnerError, "Fence set differs"):
            self.driver.restore("owner-0")
        self.driver.owner.lab.docker.assert_not_called()
        self.driver.launcher.certificate_payload.assert_not_called()

    def test_managed_activation_follows_the_new_leader_with_the_same_selection(self):
        body = {"selection": "fenced", "plan": "plan", "seeds": "seeds"}
        replies = [{"leader": None}, {"leader": 11}, {"ok": False}, {"leader": 13}, {"ok": True}]
        with patch.object(self.driver, "stable", side_effect=replies) as stable, patch.object(disaster.time, "sleep"):
            self.driver.activate(body)
        discover = mock.call(3, "leader", body)
        self.assertEqual(stable.call_args_list, [discover, discover, mock.call(3, "activate", body),
                                                 discover, mock.call(5, "activate", body)])
        with patch.object(self.driver, "stable", side_effect=[{"leader": 11}, lab.RunnerError("fenced")]):
            with self.assertRaisesRegex(lab.RunnerError, "fenced"):
                self.driver.activate(body)

    def test_managed_boot_observes_each_identity_before_starting_the_next_voter(self):
        target = MagicMock()
        self.driver.owner.replacement = SimpleNamespace(target=target)
        voters = self.voters[3:]
        expected = []
        for v in voters:
            v.update(voter_sha256="a" * 64, plan={"id": v["container"]})
            expected.extend([mock.call.start_container(v),
                             mock.call.probe(v, 80, ready=False),
                             mock.call.identity(v, v["voter_sha256"])])
        target.identity.side_effect = [v["plan"] for v in voters]
        self.driver.boot_managed_targets(voters)
        self.assertEqual(target.method_calls, expected)

        target.reset_mock()
        target.identity.side_effect = [{"id": "wrong"}]
        with self.assertRaisesRegex(lab.RunnerError, "Changed managed target"):
            self.driver.boot_managed_targets(voters)
        target.start_container.assert_called_once_with(voters[0])

    def test_managed_boot_retries_only_unconfirmed_catalog_on_the_retained_voter(self):
        target = MagicMock()
        self.driver.owner.replacement = SimpleNamespace(target=target)
        voter = self.voters[3]
        voter.update(voter_sha256="a" * 64, plan={"id": voter["container"]})
        target.probe.side_effect = ["exited", "503"]
        target.lab.docker.return_value = "75"
        target.identity.return_value = voter["plan"]
        self.driver.boot_managed_targets([voter])
        target.restart_voter.assert_called_once_with(voter)
        target.identity.assert_called_once_with(voter, voter["voter_sha256"])
        target.reset_mock()
        target.probe.side_effect = ["exited"]
        target.lab.docker.return_value = "1"
        with self.assertRaisesRegex(lab.RunnerError, "failed startup"):
            self.driver.boot_managed_targets([voter])
        target.restart_voter.assert_not_called()
        target.identity.assert_not_called()

    def test_managed_challenge_must_cover_every_writer(self):
        self.driver.managed = True
        self.driver.launcher.bind.return_value = [("owner-0", "disk-0")]
        proof = {"intent": "b" * 64, "challenge": {}, "selection": {"fence_digest": "a" * 64}}
        with patch.object(self.driver, "stable", return_value=proof):
            with self.assertRaisesRegex(lab.RunnerError, "every original writer"):
                self.driver.restore("owner-0")
        self.driver.launcher.fence.assert_not_called()
        self.driver.launcher.certificate_payload.assert_not_called()


class DockerContractTests(unittest.TestCase):
    """Each voter container's constraints and its process record."""

    CONTAINER = "f" * 64
    LIMITS = {"cpu.max": "100000 100000", "memory.max": str(3 * 1024 ** 3), "memory.swap.max": "0",
              "memory.current": "1"}

    def test_outbox_cells_run_alone_on_the_reply_loss_build(self):
        outbox, sql = {"entry": "outbox-inbox"}, {"entry": "sql-binding"}
        self.assertTrue(runner.outbox_reply_build([outbox, outbox]))
        self.assertFalse(runner.outbox_reply_build([sql]))
        with self.assertRaisesRegex(lab.RunnerError, "run alone on the reply-loss build"):
            runner.outbox_reply_build([outbox, sql])

    def test_native_image_build_mode_matches_the_outbox_reply_cut(self):
        sources = {"tools/multi-raft/primitive_runner.py": "c" * 64}
        digests = {"voter": "a" * 64, "cli": "b" * 64, "test": "d" * 64}
        revision, qualification = "f" * 40, "0"

        def image(*args):
            if args[0] == "info":
                return f"linux 2 8 {16 * 1024 ** 3}"
            if args[0] == "ps":
                return ""
            if args[0] == "image":
                return qualification if docker.SQL_REPLY_LOSS_LABEL in args[-2] else revision
            path = args[-1]
            if path.endswith(docker.MANIFEST):
                return "\n".join(f"{digest}  {name}" for name, digest in sources.items())
            role = next(role for role, name in docker.BINARIES.items() if path.endswith("/" + name))
            return f"{digests[role]}  {path}"

        instance = mock.Mock()
        instance.docker.side_effect = image
        options = (instance, "sha256:" + "1" * 64, revision, sources)
        self.assertEqual(docker.preflight(*options), digests)
        with self.assertRaisesRegex(lab.RunnerError, "SQL reply-loss build mode"):
            docker.preflight(*options, event_append_reply=True)
        qualification = "1"
        self.assertEqual(docker.preflight(*options, event_append_reply=True), digests)
        with self.assertRaisesRegex(lab.RunnerError, "SQL reply-loss build mode"):
            docker.preflight(*options)
        with self.assertRaisesRegex(lab.RunnerError, "native voter image"):
            docker.preflight(*options, event_append_reply=True, voter_only=True)

    def test_events_docker_recovers_exited_peers_before_waiting_for_quorum(self):
        with tempfile.TemporaryDirectory() as temporary:
            guest = MagicMock()
            platform = docker.Docker(guest, "image", "/guest", Path(temporary) / "private",
                                     "managed", {"target": "events"}, "events")
            platform.prefix = "10.231.12"
            platform.containers["rustfs"] = "storage"
            platform.voters = [{"slot": slot, "container": str(slot), "identity": {"node": str(slot)}}
                               for slot in range(3)]
            checked = []

            def probe(script, timeout):
                if "/health" not in script:
                    return "503"
                slot = next(i for i in range(3) if platform.address(i, "public") in script)
                checked.append(slot)
                # All three initially exited. A lone retained voter will never form a quorum.
                if slot not in platform.restarts:
                    return "exited"
                if len(platform.restarts) < 3:
                    raise AssertionError("waited for quorum before restarting the other voters")
                return "200"

            guest.run.side_effect = probe
            with patch.multiple(platform, journal=MagicMock(), network=MagicMock(),
                                start_rustfs=MagicMock(return_value={}), configure=MagicMock(),
                                provision=MagicMock(), identity=lambda voter, _: {"id": voter["container"]}), \
                    patch.object(platform, "create"), patch.object(docker, "Operator"):
                platform.deploy(3, self.CONTAINER, "events")
            self.assertEqual(checked, [0, 1, 2, 0, 1, 2])
            self.assertEqual(platform.restarts, {0: 1, 1: 1, 2: 1})
            self.assertEqual(guest.docker.call_args_list, [mock.call("start", str(i)) for i in range(3)] * 2)

    def test_movement_renews_only_capacity_invalidated_after_provisioning(self):
        with tempfile.TemporaryDirectory() as temporary:
            platform = docker.Docker(MagicMock(), "image", "/guest", Path(temporary) / "private",
                                     "managed", {"target": "events", "queue_movement": True}, "movement")
            platform.prefix = "10.231.12"
            platform.containers["rustfs"] = "storage"
            platform.voters = [{"slot": i, "identity": {"node": str(i)}} for i in range(4)]
            platform.restarts[0] = 1  # Before provisioning, the current boot is already qualified.
            platform.restarts[1] = 1
            with patch.multiple(platform, journal=MagicMock(), network=MagicMock(),
                                start_rustfs=MagicMock(return_value={}), configure=MagicMock(),
                                provision=MagicMock(), start_container=MagicMock(),
                                wait=MagicMock(), observe_standby=MagicMock(return_value={"id": "standby"}),
                                wait_events=lambda *_: platform.restarts.update({1: 2}),
                                identity=MagicMock(return_value={"id": "boot"})), \
                    patch.object(platform, "create"), patch.object(docker, "Operator"):
                platform.deploy(4, self.CONTAINER, "movement")
                platform.operator.admit.assert_called_once_with(1, "1", platform.capacity, retained_boot=True)
                renewed = [c for c in platform.identity.call_args_list if c.kwargs.get("retained_boot")]
                self.assertEqual(renewed, [mock.call(platform.voters[1], self.CONTAINER, retained_boot=True)])

    def test_events_docker_unready_survivor_cannot_strand_repeated_peer_boots(self):
        # Two voters refused activation. The third entered shutdown but
        # stayed alive. Neither peer can inspect that host on the next boot.
        for survivor in ("timeout", "200"):
            with self.subTest(survivor=survivor), tempfile.TemporaryDirectory() as temporary:
                guest = MagicMock()
                platform = docker.Docker(guest, "image", "/guest", Path(temporary) / "private",
                                         "managed", {"target": "events"}, "events")
                platform.prefix = "10.231.12"
                voters = [{"slot": i, "container": str(i)} for i in range(3)]
                guest.run.side_effect = [survivor, "exited", "exited"] * 2 + ["200"] * 3
                with patch.object(docker.time, "sleep"):
                    platform.wait_events(voters, float("inf"))
                peers = [mock.call("start", "1"), mock.call("start", "2")]
                recovery = [mock.call("stop", "--time", "60", "0", timeout=75),
                            mock.call("start", "0")] if survivor == "timeout" else []
                self.assertEqual(guest.docker.call_args_list, peers + recovery + peers)
                self.assertEqual(platform.restarts.get(0, 0), int(survivor == "timeout"))

    def test_events_docker_readiness_does_not_reset_restart_or_time_limits(self):
        with tempfile.TemporaryDirectory() as temporary:
            guest = MagicMock()
            platform = docker.Docker(guest, "image", "/guest", Path(temporary) / "private",
                                     "managed", {"target": "events"}, "events")
            platform.prefix = "10.231.12"
            voter = {"slot": 1, "container": self.CONTAINER}
            platform.restarts[1] = lab.RESTARTS
            guest.run.return_value = "exited"
            with self.assertRaisesRegex(lab.RunnerError, "exited during startup"):
                platform.wait_events([voter], float("inf"))
            guest.docker.assert_not_called()
            guest.run.return_value = "timeout"
            with self.assertRaisesRegex(lab.RunnerError, "did not become ready"):
                platform.wait_events([voter], 0)

    def test_events_docker_readiness_requires_command_and_public_ingress(self):
        with tempfile.TemporaryDirectory() as temporary:
            instance = mock.Mock()
            instance.run.return_value = "200"
            platform = docker.Docker(instance, "image", "/guest", Path(temporary) / "private",
                                     "managed", {"target": "events"}, "events")
            platform.prefix = "10.231.12"
            platform.secrets["token"] = "test"
            voter = {"slot": 0, "container": self.CONTAINER}
            platform.wait(voter, 0, ready=False)
            self.assertNotIn("/health", instance.run.call_args.args[0])
            platform.wait(voter, 0, ready=True)
            script = instance.run.call_args.args[0]
            # Exercise the actual guest loop with synthetic listener statuses.
            for observe, public, expected in ((200, 503, "timeout"), (503, 200, "timeout"), (200, 200, "200")):
                stub = f"""docker() {{ echo true; }}
curl() {{
  case "$*" in
    *:8090/observe) echo {observe} ;;
    *:8080/.well-known/cellule/health) echo {public} ;;
    *) exit 1 ;;
  esac
}}
"""
                result = subprocess.check_output(["sh", "-s"], input=stub + script, text=True, timeout=5)
                self.assertEqual(result.strip(), expected)

    def test_guest_binding_readiness_preserves_the_unenrolled_source(self):
        flags = {"guest_sql_binding": "CELLULE_PRIMITIVE_GUEST_SQL_BINDING",
                 "guest_queue_binding": "CELLULE_PRIMITIVE_GUEST_QUEUE_BINDING",
                 "guest_named_binding": "CELLULE_PRIMITIVE_GUEST_NAMED_BINDING"}
        for runtime, feature in docker.GUEST_FEATURES.items():
            for probe in (None, *flags):
                with self.subTest(runtime=runtime, probe=probe), tempfile.TemporaryDirectory() as temporary:
                    instance = mock.Mock()
                    instance.run.return_value = "200"
                    deployment = {"feature": feature, **{profile: profile == probe for profile in flags}}
                    package = {name: b"verified member" for name in docker.GUEST_FILES[runtime]}
                    platform = docker.Docker(instance, "image", "/guest", Path(temporary) / "private",
                                             "unmanaged", deployment, "guest", package_files=package, runtime=runtime)
                    platform.prefix = "10.231.12"
                    platform.secrets["token"] = "readiness-test-token"
                    environment = {}
                    platform.guest_application(environment)
                    self.assertEqual({variable: environment[variable] for variable in flags.values()
                                      if variable in environment}, {flags[probe]: "1"} if probe else {})
                    platform.wait({"slot": 0, "container": self.CONTAINER}, 30, ready=True)
                    script = instance.run.call_args.args[0]
                    if probe:
                        self.assertIn("http://10.231.12.10:8090/observe", script)
                        self.assertIn('authorization: Bearer $TOKEN', script)
                        self.assertNotIn("/cells/one", script)
                    else:
                        self.assertIn("http://10.231.12.10:8080/cells/one", script)

    def test_managed_guest_admits_measured_voters_before_public_readiness(self):
        profiles = product(docker.GUEST_FEATURES.items(), ("materialized", "extents"), ("quorum", "s3"), (1, 2),
                           ("guest_storage_retry", "guest_named_binding", "guest_sql_binding", "guest_queue_binding"),
                           (3, 4))
        for (runtime, feature), image, minimum, occupancy, probe, slots in profiles:
            with (
                self.subTest(runtime=runtime, image=image, minimum=minimum, occupancy=occupancy,
                             probe=probe, slots=slots),
                tempfile.TemporaryDirectory() as temporary,
            ):
                deployment = {"feature": feature, "target": "queue" if probe == "guest_queue_binding" else "sql",
                              probe: True, "image": image, "minimum": minimum, "occupancy": occupancy}
                package = {name: b"verified member" for name in docker.GUEST_FILES[runtime]}
                platform = docker.Docker(MagicMock(), "image", "/guest", Path(temporary) / "private",
                                         "managed", deployment, "guest", package_files=package, runtime=runtime)
                platform.prefix = "10.231.12"
                platform.voters = [{"slot": slot, "container": str(slot), "identity": {"node": str(slot)}}
                                   for slot in range(slots)]
                platform.containers["rustfs"] = "storage"
                calls = []

                def wait(voter, timeout, ready):
                    calls.append(("ready" if ready else "boot", voter["slot"]))

                def identify(voter, digest):
                    calls.append(("identity", voter["slot"]))
                    return {"id": voter["container"], "cgroup": f"slot-{voter['slot']}"}

                def operator(nodes, capacity, target):
                    self.assertEqual((nodes, capacity, target),
                                     (["0", "1", "2"], platform.capacity, deployment["target"]))
                    self.assertEqual([voter["process"]["id"] for voter in platform.voters[:3]], nodes)
                    calls.append(("operator", None))

                with (
                    patch.multiple(platform, journal=MagicMock(), network=MagicMock(),
                                   start_rustfs=MagicMock(return_value={}), configure=MagicMock(),
                                   provision=MagicMock(), wait=wait, identity=identify, observe_standby=identify),
                    patch.object(platform, "create"),
                    patch.object(docker, "require_lab_capacity") as lab_capacity,
                    patch.object(docker, "Operator") as cli,
                ):
                    cli.return_value.provision.side_effect = operator
                    _, records, _ = platform.deploy(slots, self.CONTAINER, "guest")
                standby = [("identity", 3)] if slots == 4 else []
                self.assertEqual(calls, standby
                                 + [(phase, slot) for phase in ("boot", "identity") for slot in range(3)]
                                 + [("operator", None)]
                                 + [(phase, slot) for phase in ("ready", "identity") for slot in range(3)])
                self.assertTrue(records[0]["endpoints"]["admin"].endswith(":8091"))
                self.assertTrue(all(record["endpoints"]["observation"].endswith("/observe") for record in records))
                if slots == 4:
                    lab_capacity.assert_called_once_with(platform.lab, slots)
                    self.assertEqual(records[3]["role"], "standby")
                else:
                    lab_capacity.assert_not_called()
                for record in records:
                    endpoints = record["endpoints"]
                    self.assertEqual(endpoints["command"],
                                     endpoints["observation"].removesuffix("/observe")
                                     if slots == 4 else endpoints["public"])

    def test_coordinated_clock_action_checks_all_voters_before_replacing_offsets(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            guest = MagicMock()
            guest.run.side_effect = lambda script, timeout: subprocess.run(
                ["sh", "-c", script], capture_output=True, check=True, timeout=timeout, text=True,
            ).stdout
            platform = docker.Docker(guest, "image", "/guest", root / "private", "managed", {}, "owned")
            processes = [char * 64 for char in "abc"]
            clocks = [root / f"clock {slot}" for slot in range(3)]
            initial = [120, 200, 0]
            platform.voters = [
                {"slot": slot, "container": process, "plan": {"id": process}, "clock_directory": str(clock)}
                for slot, (process, clock) in enumerate(zip(processes, clocks))
            ]
            for clock, offset in zip(clocks, initial):
                clock.mkdir()
                (clock / "offset-ms").write_text(f"{offset}\n")
            def inspection(slot, status):
                labels = {docker.LABEL: "owned", docker.ROLE: "voter", docker.SLOT: str(slot)}
                return f"{processes[slot]} {status} {json.dumps(labels)}"
            guest.docker.return_value = "\n".join(
                inspection(slot, "paused" if slot == 2 else "running") for slot in range(3))
            with self.assertRaisesRegex(lab.RunnerError, "Slot 2 is not an owned running voter"):
                platform.control_voter("clock-offset-voters", 0, processes[0], -5300)
            guest.run.assert_not_called()
            self.assertEqual(platform.clock_events, [])

            guest.docker.return_value = "\n".join(inspection(slot, "running") for slot in range(3))
            (clocks[2] / "offset.batch").write_text("unexpected")
            with self.assertRaises(subprocess.CalledProcessError):
                platform.control_voter("clock-offset-voters", 0, processes[0], -5300)
            self.assertEqual([(clock / "offset-ms").read_text() for clock in clocks],
                             [f"{offset}\n" for offset in initial])
            self.assertEqual(platform.clock_events, [])
            (clocks[2] / "offset.batch").unlink()
            guest.run.reset_mock()

            self.assertEqual(platform.control_voter("clock-offset-voters", 0, processes[0], -5300),
                             {"process": processes[0], "offset_ms": -5300})
            self.assertEqual(guest.run.call_count, 1)
            self.assertEqual(guest.docker.call_args.args[-3:], tuple(processes))
            for clock in clocks:
                self.assertEqual((clock / "offset-ms").read_text(), "-5300\n")
                self.assertEqual((clock / "offset-ms").stat().st_mode & 0o777, 0o444)
                self.assertFalse((clock / "offset.batch").exists())
            self.assertEqual([event["Actor"] for event in platform.clock_events], [
                {"ID": process, "Attributes": {"before": str(offset), "after": "-5300"}}
                for process, offset in zip(processes, initial)
            ])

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

    def test_docker_redeploy_stops_every_voter_before_pushing_the_selection(self):
        commands, pushed = [], []
        containers = [char * 64 for char in "abc"]
        states = dict.fromkeys(containers, "running")

        class Lab:
            def docker(self, *args, timeout):
                commands.append(args)
                if args[0] == "inspect":
                    return "\n".join(
                        f"{name} {states[name]} "
                        + json.dumps({docker.LABEL: "owned", docker.ROLE: "voter", docker.SLOT: str(slot)})
                        for slot, name in enumerate(args[-3:]))
                return "0" if args[0] == "wait" else ""

            def push(self, root, files):
                commands.append(("push",))
                pushed.append((root, {name: json.loads(data) for name, (data, _) in files.items()}))

        with tempfile.TemporaryDirectory() as directory:
            platform = docker.Docker(Lab(), "unused", "/guest", Path(directory) / "private",
                                     "managed", {"target": "events"}, "owned")
            platform.voters = [{"slot": slot, "container": name, "configuration": {"slot": slot},
                                "plan": {"id": name, "voter_sha256": "v"}}
                               for slot, name in enumerate(containers)]
            waits = []
            identity = lambda voter, digest: voter["plan"]
            with patch.object(platform, "wait", side_effect=lambda voter, *args, **kwargs: waits.append(
                    (voter["slot"], args, kwargs))), patch.object(platform, "identity", side_effect=identity):
                states[containers[2]] = "exited"
                with self.assertRaisesRegex(lab.RunnerError, "Slot 2 is not an owned running voter"):
                    platform.control_voter("redeploy", 0, containers[0], None, "successor")
                self.assertEqual([args[0] for args in commands], ["inspect"])
                states[containers[2]] = "running"
                commands.clear()
                result = platform.control_voter("redeploy", 0, containers[0], None, "successor")
        stops = [(command, name) for name in containers for command in ("stop", "wait")]
        self.assertEqual([(args[0], args[-1]) for args in commands[1:7]], stops)
        self.assertEqual(commands[7], ("push",))
        self.assertEqual([args for args in commands[8:]], [("start", name) for name in containers])
        self.assertEqual(pushed, [(platform.root, {f"slot-{slot}/config.json": {"slot": slot, "selection": "successor"}
                                                   for slot in range(3)})])
        self.assertEqual(waits, [(slot, (120,), {"ready": True, "restart_exits": False}) for slot in range(3)])
        self.assertEqual(result["process"], containers[0])
        self.assertEqual(result["redeploy"]["selection"], "successor")

    def test_queue_store_cut_requires_fixture_and_owned_store(self):
        voter, store = self.CONTAINER, "b" * 64
        labels = {docker.LABEL: "owned", docker.ROLE: "voter", docker.SLOT: "0"}
        tags = {docker.LABEL: "other", docker.ROLE: "rustfs"}
        actions = []

        class Lab:
            state = "running"

            def docker(self, *args, timeout):
                if args[-1] == voter:
                    return f"{voter} running {json.dumps(labels)}"
                if args[0] == "inspect":
                    if args[1] == "--type":
                        return f"{store} {self.state} {json.dumps(tags)}"
                    return self.state
                actions.append((args[0], args[-1]))
                self.state = "running" if args[0] == "start" else "exited"

        with tempfile.TemporaryDirectory() as directory:
            platform = docker.Docker(Lab(), "unused", "/guest", Path(directory) / "private",
                                     "managed", {"target": "events"}, "owned")
            platform.voters = [{"slot": 0, "container": voter, "plan": {"id": voter}}]
            platform.containers["rustfs"] = store
            with self.assertRaisesRegex(lab.RunnerError, "Wrong successor"):
                platform.control_voter("redeploy", 0, voter, selection="queue-successor")
            with self.assertRaisesRegex(lab.RunnerError, "No active archive"):
                platform.control_voter("store-down", 0, voter)
            platform.deployment["queue_archive"] = True
            with self.assertRaisesRegex(lab.RunnerError, "another execution"):
                platform.control_voter("store-down", 0, voter)
            self.assertEqual(actions, [])
            tags[docker.LABEL] = "owned"
            for cut in ("store-down", "store-up"):
                self.assertEqual(platform.control_voter(cut, 0, voter)["store"], store)
            self.assertEqual(actions, [("stop", store), ("start", store)])

    def test_queue_redeploy_journal_needs_clean_stop_before_restart(self):
        voters = ["a", "b", "c"]
        observation = {"processes": [{"id": v} for v in voters], "events": [
            {"kind": kind, "subjects": voters} for kind in ("undeployed", "redeployed")]}
        stops = [("container", "die", v, {"exitCode": "0"}, 1) for v in voters]
        starts = [("container", "start", v, {}, 2) for v in voters]
        coverage.check_journal(stops + starts, observation, cell_queue=True)
        for broken in (stops[1:] + starts, starts + stops, stops + starts[:-1]):
            with self.assertRaisesRegex(ValueError, "journal lacks"):
                coverage.check_journal(broken, observation, cell_queue=True)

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

    def test_lease_expiry_requires_a_joined_typed_fence_and_the_process_journal(self):
        container = self.CONTAINER
        labels = {docker.LABEL: "owned", docker.ROLE: "voter", docker.SLOT: "0"}
        expiry = {"event": "daemon_node_stopped", "outcome": "fenced", "fence_code": 3,
                  "reason": "node_lease_expired"}
        wrong = {**expiry, "reason": "node_lease_mismatch"}
        started = "2026-04-01T00:00:00.000000000Z"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            guest = MagicMock()
            platform = docker.Docker(guest, "image", "/guest", root / "private", "managed",
                                     {"lease_expiry_probe": True}, "owned")
            platform.voters = [{"slot": 0, "container": container, "plan": {"id": container}}]
            inspect = f"{container} exited {json.dumps(labels)}"
            guest.docker.side_effect = [inspect]
            with self.assertRaisesRegex(lab.RunnerError, "No resumed lease-expiry probe"):
                platform.control_voter("wait-lease-expired", 0, container)
            platform.voters[0]["lease_probe_rewound"] = True
            guest.docker.side_effect = [inspect, started, "1", json.dumps(wrong)]
            with self.assertRaisesRegex(lab.RunnerError, "exact joined node lease-expiry report"):
                platform.control_voter("wait-lease-expired", 0, container)
            guest.docker.side_effect = [inspect, started, "1", "warning\n" + json.dumps(expiry)]
            self.assertEqual(platform.control_voter("wait-lease-expired", 0, container),
                             {"process": container, "exit_code": 1})
            guest.docker.assert_called_with("logs", "--since", started, container, timeout=15)
            self.assertEqual(platform.lease_expiry["report"], expiry)

            def event(kind, action, **attributes):
                return json.dumps({"Type": kind, "Action": action, "timeNano": 1,
                                   "Actor": {"ID": container, "Attributes": attributes}})

            steps = [event("container", "pause"), event("container", "unpause"),
                     event("container", "die", exitCode="1"),
                     event("runner-clock", "offset", before="0", after="-30000")]
            journal = root / "journal.jsonl"
            journal.write_text("\n".join(steps))
            self.assertEqual(runner.check_lease_expiry_journal(platform.lease_expiry, root), platform.lease_expiry)
            journal.write_text("\n".join(steps[1:]))
            with self.assertRaisesRegex(lab.RunnerError, "resume and exit"):
                runner.check_lease_expiry_journal(platform.lease_expiry, root)
            journal.write_text("\n".join(steps[:-1]))
            with self.assertRaisesRegex(lab.RunnerError, "lacks its suspended rewind"):
                runner.check_lease_expiry_journal(platform.lease_expiry, root)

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
            platform.storage_prefix, platform.storage_network = "10.231.8", "n-objects"
            voter = {"slot": 0, "disk": "/guest/slot-0", "identity": {"label": "primitive-0"},
                     "plan": {"id": container}}
            platform.voters = [voter]
            platform.create(voter)
            with self.assertRaisesRegex(lab.RunnerError, "no planned clock"):
                platform.control_voter("clock-offset", 0, container, -2501)
            voter["clock_directory"] = str(clock)
            platform.create(voter)
            confirmed_ns = 1_801_023_004_005_006_007
            with mock.patch.object(docker.time, "time_ns", return_value=confirmed_ns):
                self.assertEqual(platform.control_voter("clock-offset", 0, container, -2501),
                                 {"process": container, "offset_ms": -2501})
            self.assertEqual(platform.clock_events, [{
                "Type": "runner-clock", "Action": "offset",
                "Actor": {"ID": container, "Attributes": {"before": "0", "after": "-2501"}},
                "timeNano": confirmed_ns,
            }])
            self.assertEqual((clock / "offset-ms").read_text(), "-2501\n")
            self.assertEqual((peer / "offset-ms").read_text(), "0\n")
            self.assertEqual((clock / "offset-ms").stat().st_mode & 0o777, 0o444)
        (ordinary, ordinary_env), (clocked, clocked_env) = commands
        self.assertNotIn("LD_PRELOAD", ordinary_env)
        self.assertIn(f"type=bind,src={clock},dst={docker.CLOCK_DIRECTORY},readonly", clocked)
        self.assertEqual(clocked_env["LD_PRELOAD"], docker.CLOCK_SHIM)
        self.assertEqual(clocked_env["CELLULE_PRIMITIVE_CLOCK_FILE"], f"{docker.CLOCK_DIRECTORY}/offset-ms")
        self.assertNotIn(docker.CLOCK_SHIM, ordinary)

    def test_voter_containers_are_constrained_and_keep_secrets_out_of_arguments(self):
        commands = []

        class Lab:
            context = "colima-cellule-multi-raft-test"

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
        self.assertIn("io.cellule.primitive.run=sql-binding-retry-mms1-1", options)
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

    def test_packaged_standby_keeps_its_image_and_measures_the_launched_daemon(self):
        container = self.CONTAINER
        cgroup = f"/system.slice/docker-{container}.scope"
        disk = "/guest/guest/slot-3"
        digest = "1" * 64
        node = "2" * 32
        for runtime, feature in docker.GUEST_FEATURES.items():
            with self.subTest(runtime=runtime), tempfile.TemporaryDirectory() as temporary:
                actions = []
                package = {name: b"verified member" for name in docker.GUEST_FILES[runtime]}
                guest = MagicMock()
                deployment = {"feature": feature, "target": "sql", "guest_storage_retry": True,
                              "image": "materialized", "minimum": "quorum", "occupancy": 1}
                platform = docker.Docker(guest, "image", "/guest", Path(temporary) / "private",
                                         "managed", deployment, "guest", package_files=package, runtime=runtime)
                platform.prefix, platform.storage_prefix = "10.231.7", "10.231.8"
                platform.network_name, platform.storage_network = "peer", "objects"
                platform.user, platform.bucket = "1000:1000", "isolated"
                standby = {"slot": 3, "role": "standby", "disk": disk,
                           "identity": {"label": "primitive-3", "node": node}}
                platform.voters = [None, None, None, standby]
                platform.operator = MagicMock(admin="http://operator")
                binary_root, binaries = docker.image_binaries(feature, runtime)
                executable = f"{binary_root}/{binaries['voter']}"
                labels = {docker.LABEL: "guest", docker.ROLE: "voter", docker.SLOT: "3",
                          docker.SLOT_ROLE: "standby"}

                def docker_action(*args, **_options):
                    actions.append(args)
                    if args[0] == "inspect":
                        template = args[-2]
                        if template == "{{.State.Pid}}":
                            return "123"
                        if template == "{{.State.Running}} {{.State.ExitCode}}":
                            return "false 0"
                        return f"{container} exited {json.dumps(labels)}"
                    if args[0] == "exec":
                        path = args[-1]
                        staged = {docker.V8_BUNDLE: "app.bundle.js",
                                  docker.PYTHON_INVENTORY: "python-inventory.json"}
                        return f"{coverage.sha(package[staged[path]]) if path in staged else digest}  {path}"
                    return container

                def shell(script, **_options):
                    actions.append(script)
                    if "/proc/123/cgroup" in script:
                        values = [cgroup, *(f"{name} {value}" for name, value in self.LIMITS.items())]
                        if "du --summarize" in script:
                            values.append(f"65536\t{disk}")
                        return "\n".join(values)
                    if "while :; do" in script:
                        return "200"
                    if "http://10.231.7.13:8090/observe" in script:
                        return json.dumps({"slot": 3, "standby": True, "node": node, "groups": []})
                    if script.startswith("cat "):
                        return "{}"
                    return ""

                guest.docker.side_effect = docker_action
                guest.run.side_effect = shell
                platform.operator.admit.side_effect = lambda index, _node, capacity: capacity(index, 7)
                platform.create(standby)
                standby["plan"] = platform.observe_standby(standby, digest)
                self.assertEqual(platform.control_voter("start", 3, container),
                                 {"process": container, "capacity": {}, "admin": "http://operator"})
                platform.operator.admit.assert_called_once_with(3, node, platform.capacity)
                self.assertTrue(standby["admitted"])

                create = actions[0]
                entrypoint = create.index("--entrypoint")
                self.assertEqual(create.count("--entrypoint"), 1)
                self.assertEqual(create[entrypoint + 1], "/bin/sh")
                self.assertEqual(create[create.index("-c") + 3], executable)
                self.assertIn(f"type=bind,src=/guest/guest/application,dst={docker.GUEST_MOUNTS[runtime]},readonly",
                              create)
                measured = actions.index(("exec", container, "sha256sum", executable))
                stopped = actions.index(("stop", "--time", "5", container))
                ready = next(index for index, item in enumerate(actions)
                             if isinstance(item, str) and "while :; do" in item)
                live = actions.index(("exec", container, "sha256sum", "/proc/1/exe"))
                self.assertLess(measured, stopped)
                self.assertLess(stopped, ready)
                self.assertLess(ready, live)
                self.assertIn("http://10.231.7.13:8090/observe", actions[ready])
                self.assertNotIn("/cells/one", actions[ready])
                capacity = next(item for item in actions if isinstance(item, str) and "<<'BODY'" in item)
                self.assertEqual(json.loads(capacity.splitlines()[-2])["used_durable_bytes"], 65536)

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
    def test_two_native_images_from_one_revision_keep_their_own_executables(self):
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory)
            revision = "a" * 40
            inventory = runner.load_inventory()
            attempts = []
            expected = {}
            for entry, variant in (("sql-binding", "b" * 64), ("outbox-inbox", "c" * 64)):
                planned = runner.plan(inventory, [entry], ["retry"])[0]
                binary_dir = Path("binaries/native") / variant
                files = {name: f"{entry} {role}".encode() if role != "test" else b"shared test"
                         for role, name in docker.BINARIES.items()}
                digests = {role: coverage.sha(files[name]) for role, name in docker.BINARIES.items()}

                def copy_from_image(command, *args):
                    if command == "cp":
                        Path(args[1]).write_bytes(files[Path(args[0]).name])
                    return "staging"

                instance = mock.Mock()
                instance.docker.side_effect = copy_from_image
                instance.run.side_effect = ["", "\n".join(f"{digest}  {role}" for role, digest in digests.items())]
                digests = docker.stage_image(instance, f"sha256:{variant}", report, "/guest/report", digests,
                                             binary_dir=binary_dir)
                self.assertIn(f"/guest/report/{binary_dir}", instance.run.call_args.args[0])
                execution = Path("executions") / entry
                prefix = execution / "artifacts"
                (report / prefix).mkdir(parents=True)
                for name in ("observations.json", "ledger.json"):
                    (report / prefix / name).write_text("{}")
                for name in ("output.log", "journal.jsonl"):
                    (report / execution / name).write_text("fixture\n")
                cell = planned["cells"][0]
                case = planned["case"]
                context = {"cell": cell["cell"], "case": case, "configuration": cell["configuration"],
                           "binaries": digests, "artifact_prefix": str(prefix)}
                context_path = execution / "context.json"
                (report / context_path).write_text(json.dumps(context))
                argv = [str(binary_dir / "test"), case, "--exact", "--test-threads=1", "--nocapture"]
                attempts.append({"execution": entry, "cells": [cell["cell"]], "passed": True, "evidence": True,
                                 "source_revision": revision, "exit_code": 0, "argv": argv,
                                 "checks": {str(context_path): {"passed": True}}})
                expected[cell["cell"]] = argv, digests
            (report / "attempts.json").write_text(json.dumps(attempts))
            with mock.patch.object(runner, "source_manifest", return_value={}):
                summary = runner.assemble(report)
            self.assertEqual((summary["status"], summary["cited_cells"]), ("diagnostic", 2))
            result = json.loads((report / "report.json").read_text())
            manifests = {manifest["id"]: manifest for manifest in result["binaries"]}
            self.assertEqual(len(manifests), 8)
            for run in result["runs"]:
                argv, digests = expected[run["cell"]]
                self.assertEqual(run["command"]["argv"], argv)
                self.assertEqual(manifests[run["binaries"]["test"]]["artifact"]["path"], argv[0])
                self.assertEqual({role: manifests[ident]["artifact"]["sha256"]
                                  for role, ident in run["binaries"].items()}, digests)
            attempts[1]["argv"][0] = attempts[0]["argv"][0]
            (report / "attempts.json").write_text(json.dumps(attempts))
            with self.assertRaisesRegex(lab.RunnerError, "staged native binaries differ"):
                runner.assemble(report)

    def test_the_report_cites_one_passing_docker_run_per_cell(self):
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory)
            (report / "binaries/native").mkdir(parents=True)
            for role in ("voter", "cli", "test"):
                (report / "binaries/native" / role).write_bytes(role.encode())
            planned = runner.plan(runner.load_inventory(), ["sql-binding"], ["retry"])[0]
            binaries = {role: coverage.sha(role.encode()) for role in runner.ROLES}
            binaries["application"] = binaries["voter"]
            contexts = []
            for index, cell in enumerate(planned["cells"]):
                prefix = f"executions/x-1/cells/{index}"
                (report / prefix / "artifacts").mkdir(parents=True)
                for name in ("observations.json", "ledger.json"):
                    (report / prefix / "artifacts" / name).write_text("{}")
                context = {"cell": cell["cell"], "case": planned["case"], "configuration": cell["configuration"],
                           "binaries": binaries,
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

    def test_report_uses_each_guest_feature_package_and_observed_executables(self):
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory)
            inventory = runner.load_inventory()
            revision = "a" * 40
            attempts = []
            for feature, runtime in (("javascript", "v8"), ("python", "cpython")):
                planned = runner.plan(inventory, [f"{feature}-cell-storage"], ["retry"])[0]
                package = runner.stage_guest_package(report, revision, f"{runtime} fixture".encode(),
                                                    feature=feature, runtime=runtime)
                binaries = {"application": package["artifact"]["sha256"]}
                for role in ("voter", "cli", "test"):
                    data = f"{feature} {role}".encode()
                    (report / "binaries" / feature / role).write_bytes(data)
                    binaries[role] = coverage.sha(data)
                self.assertEqual(len(planned["cells"]), 1)
                cell = planned["cells"][0]
                execution = f"executions/{feature}-1"
                prefix = f"{execution}/artifacts"
                (report / prefix).mkdir(parents=True)
                for name in ("observations.json", "ledger.json"):
                    (report / prefix / name).write_text("{}")
                for name in ("output.log", "journal.jsonl"):
                    (report / execution / name).write_text("fixture\n")
                context = {"cell": cell["cell"], "case": planned["case"], "configuration": cell["configuration"],
                           "binaries": binaries, "artifact_prefix": prefix}
                context_path = f"{execution}/context.json"
                (report / context_path).write_text(json.dumps(context))
                attempts.append({"execution": f"{feature}-1", "cells": [cell["cell"]], "passed": True, "evidence": True,
                                 "source_revision": revision, "exit_code": 0, "argv": [f"binaries/{feature}/test"],
                                 "checks": {context_path: {"passed": True}}})
            (report / "attempts.json").write_text(json.dumps(attempts))
            with mock.patch.object(runner, "source_manifest", return_value={}):
                summary = runner.assemble(report)
            self.assertEqual((summary["status"], summary["cited_cells"]), ("diagnostic", 2))
            result = json.loads((report / "report.json").read_text())
            manifests = {role["id"]: role for role in result["binaries"]}
            for run in result["runs"]:
                feature = run["configuration"]["feature"]
                self.assertEqual(set(run["binaries"]), set(runner.ROLES))
                for role, ident in run["binaries"].items():
                    manifest = manifests[ident]
                    name = "application.tar" if role == "application" else role
                    self.assertEqual((manifest["role"], manifest["feature"]), (role, feature))
                    self.assertEqual(manifest["artifact"]["path"], f"binaries/{feature}/{name}")
            (report / "binaries/python/voter").write_bytes(b"replacement")
            with self.assertRaisesRegex(lab.RunnerError, "staged python binaries differ"):
                runner.assemble(report)


if __name__ == "__main__":
    unittest.main()
