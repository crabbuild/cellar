# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Negative tests for the delivery gate, not tests of the proposed Raft runtime."""

import copy
import hashlib
import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location("cell_group_plan", Path(__file__).with_name("plan.py"))
plan = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(plan)


class PlanTests(unittest.TestCase):
    def setUp(self):
        self.manifest = plan.read_json(plan.PACKAGE / "tasks.json")
        for task in self.manifest["tasks"]:
            task.update(status="TODO", evidence=[])
        self.baseline = plan.read_json(plan.PACKAGE / "baseline.json")
        self.profiles = plan.read_json(plan.PACKAGE / "profiles.json")
        self.temp = tempfile.TemporaryDirectory(prefix="cell-group-plan-test-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.revision = "a" * 40
        self.executable = "b" * 64
        self.profile_digest = "c" * 64
        self.host_package = plan.read_host_package((plan.ROOT / plan.HOST_MANIFEST).read_bytes())
        self.toolchain = self.manifest["toolchain"]

    def contract(self):
        return plan.validate_contract(self.manifest, self.baseline, self.profiles, plan.ROOT)

    def put(self, name, value):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(value if isinstance(value, str) else json.dumps(value))
        return {"path": name, "sha256": plan.digest(path)}

    def git(self, *args):
        return subprocess.check_output(["git", "-c", "core.hooksPath=/dev/null", "-c", "commit.gpgsign=false",
                                        "-c", "user.name=Plan Validator Test", "-c", "user.email=plan-test@example.invalid",
                                        *args], cwd=self.root, text=True, stderr=subprocess.DEVNULL).strip()

    def evidence(self, task=None):
        task = task or self.manifest["tasks"][0]
        cohort = self.manifest["tasks"] if task["id"] == "CG-16" else [task]
        paths = {self.baseline["anchors"][a]["path"] for item in cohort for a in item["anchors"]}
        paths.update(f'crates/cellar/tests/{item["test_target"]}.rs' for item in cohort)
        record = {"format": 1, "task_id": task["id"], "source_revision": self.revision,
                  "executable_sha256": self.executable, "environment": "Synthetic validator fixture only",
                  "limitations": "Not runtime evidence", "source_inputs": [], "commands": [], "profiles": []}
        for path in sorted(paths):
            content = self.source_bytes(self.root, self.revision, path)
            record["source_inputs"].append({"path": path, "sha256": hashlib.sha256(content).hexdigest()})
        for index, command in enumerate(plan.commands_for(task, self.manifest, self.host_package)):
            output = "Command exited successfully.\n"
            if command[-1] == "--list":
                target = command[command.index("--test") + 1]
                output = "\n".join(c["name"] + ": test" for item in cohort if item["test_target"] == target
                                   for c in item["test_cases"]) + "\n"
            elif "--exact" in command:
                name = command[command.index("--exact") - 1]
                output = f"running 1 test\ntest {name} ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 3 filtered out; finished in 0.01s\n"
                if name in plan.DISASTER_STORES:
                    output += "".join(f"CG-13 RustFS {store} {mode}\n" for store in plan.DISASTER_STORES[name]
                                      for mode in ("materialized", "extents"))
            elif command[0] == "cargo" and command[2] == "test":
                output = "running 1 test\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 filtered out; finished in 0.01s\n"
            item = self.put(f".cellar/commands/{task['id']}/{index}.log", output)
            record["commands"].append({"argv": command, "exit_code": 0, "output": item["path"], "sha256": item["sha256"]})
        return record

    def source_bytes(self, root, revision, path):
        if path == plan.SDK_WORKFLOW:
            self.assertEqual(revision, self.revision)
            return f"env:\n  RUST_VERSION: {self.toolchain}\n".encode()
        if path == plan.HOST_MANIFEST:
            self.assertEqual(revision, self.revision)
            return f'[package]\nname = "{self.host_package}"\n'.encode()
        return path.encode()

    def verify_evidence(self, record, changed=b""):
        with patch.object(plan, "git_bytes", side_effect=self.source_bytes), \
                patch.object(plan.subprocess, "check_output", return_value=changed):
            return plan.check_evidence(self.manifest["tasks"][0], record, self.manifest, self.baseline,
                                       self.profiles, self.profile_digest, self.root)

    def managed_disaster_fixture(self, profile):
        deployments = []
        for cohort in range(profile["repetitions"] * len(profile["image_modes"])):
            for scenario in ("managed-reclaimed", "managed-unpublished", "managed-published"):
                directory = f"cohort-{cohort:03}/scenario-{scenario}"
                prefix = f'.cellar/profiles/{profile["id"]}/managed-topology/{directory}'
                observations, voters = [], {}
                for generation in (0, 1):
                    for slot in range(profile["nodes"]):
                        container = hashlib.sha256(f"{directory}/{generation}/{slot}".encode()).hexdigest()
                        references = []
                        for epoch in range(1, 2 + generation):
                            body = json.dumps({"validator_fixture_only": True, "container": container, "epoch": epoch})
                            capacity = f"capacity-{hashlib.sha256(body.encode()).hexdigest()}.json"
                            observations.append(self.put(f"{prefix}/{capacity}", body))
                            references.append(capacity)
                        voters[container] = {"generation": generation, "slot": slot, "capacity": references,
                                             "name": f"node-{generation}-{slot}", "volume": f"disk-{generation}-{slot}"}
                placement = {"format": 1, "owner": directory, "voters": voters, "validator_fixture_only": True}
                journal = {"format": 1, "run_id": directory, "revoked": [0], "nodes": [
                    {"container_id": container, **{key: row[key] for key in ("generation", "name", "volume")}}
                    for container, row in voters.items()]}
                observations.append(self.put(f"{prefix}/managed-launcher.json", journal))
                observations.append(self.put(f"{prefix}/managed-docker.json", placement))
                deployments.append({"directory": directory, "observations": observations})
        return deployments

    def profile_fixture(self, pid="mixed_quorum"):
        profile = next(p for p in self.profiles["profiles"] if p["id"] == pid)
        metrics = {name: next(iter(bounds.values())) for name, bounds in profile["checks"].items()}
        for name in profile["ratios"]:
            metrics[name] = min(1.0, profile["checks"][name].get("max", 1.0))
        ledger = self.put(f".cellar/profiles/{pid}/ledger.jsonl", '{"validator_fixture_only": true}\n')
        if pid == "rustfs_disaster":
            ledgers = []
            for ordinal in range(profile["repetitions"] * len(profile["image_modes"])):
                for namespace in ("managed", "unmanaged"):
                    for cut in ("reclaimed", "unpublished", "published"):
                        key = {"cohort": ordinal, "scenario": f"{namespace}-{cut}"}
                        name = f"cohort-{ordinal:03}-{namespace}-{cut}.jsonl"
                        ledgers.append({**key, **self.put(f".cellar/profiles/{pid}/ledgers/{name}", key)})
            ledger = self.put(f".cellar/profiles/{pid}/ledger.json",
                              {"format": 1, "run_id": "fixture", "ledgers": ledgers})
        rows = []
        for variant, occupancies in [("replacement", profile["occupancies"]), ("historical", [1] if profile["historical_control"] else [])]:
            for occupancy in occupancies:
                for mode in profile["image_modes"]:
                    for rep in range(1, profile["repetitions"] + 1):
                        row = {"variant": variant, "occupancy": occupancy, "image_mode": mode, "repetition": rep,
                               "source_revision": self.revision if variant == "replacement" else profile["historical_revision"],
                               "executable_sha256": self.executable, "ledger_sha256": ledger["sha256"],
                               "measured_seconds": profile["duration_seconds"], "metrics": copy.deepcopy(metrics)}
                        row.update({k: profile[k] for k in ("cells", "nodes", "voters", "offered_requests_per_second")})
                        for name, ratio in profile["ratios"].items():
                            row["metrics"].setdefault(ratio["numerator"], 100)
                            row["metrics"].setdefault(ratio["denominator"], 100)
                            if variant == "replacement" and occupancy in profile["gate_occupancies"] and metrics[name] < 1:
                                row["metrics"][ratio["numerator"]] = row["metrics"][ratio["denominator"]] * metrics[name]
                        rows.append(row)
        measured = {"metrics": metrics, "cohorts": rows}
        measurements = self.put(f".cellar/profiles/{pid}/measurements.json", measured)
        topology = {"kind": profile["topology"], "nodes": [
            {"id": str(n), "physical_host": f"host{n}", "failure_domain": f"domain{n % 3}"}
            for n in range(profile["nodes"])]}
        if pid == "rustfs_disaster":
            topology["managed_deployments"] = self.managed_disaster_fixture(profile)
        topology_item = self.put(f".cellar/profiles/{pid}/topology.json", topology)
        faults = self.put(f".cellar/profiles/{pid}/faults.json", {"fixture": True})
        verification = {"source_revision": self.revision, "complete": True, "ledger_sha256": ledger["sha256"],
                        "topology_sha256": topology_item["sha256"], "fault_schedule_sha256": faults["sha256"],
                        "measurements_sha256": measurements["sha256"]}
        report = {"format": 1, "profile_id": pid, "source_revision": self.revision,
                  "profiles_sha256": self.profile_digest, "executable_sha256": self.executable,
                  "environment": "Synthetic validator fixture only", "topology": profile["topology"],
                  "metrics": metrics, "artifacts": {"ledger": ledger, "measurements": measurements,
                      "topology": topology_item, "fault_schedule": faults,
                      "verification": self.put(f".cellar/profiles/{pid}/verification.json", verification)}}
        return profile, report

    def edit_artifact(self, report, role, change):
        item = report["artifacts"][role]
        content = plan.read_json(self.root / item["path"])
        change(content)
        report["artifacts"][role] = self.put(item["path"], content)
        if role == "measurements":
            self.edit_artifact(report, "verification", lambda obj: obj.update(measurements_sha256=report["artifacts"][role]["sha256"]))

    def verify_profile(self, profile, report):
        plan.check_profile(report, profile, self.profile_digest, self.revision, self.root, self.executable)

    def test_current_contract(self):
        stats = self.contract()
        self.assertEqual(stats["tasks"], 17)
        self.assertGreaterEqual(stats["required_cases"], 83)
        self.assertEqual(stats["invariants"], 14)

    def test_evidence_coverage_keeps_frozen_base_after_baseline_advances(self):
        record = self.evidence()
        self.baseline["source_revision"] = "f" * 40
        with patch.object(plan, "git_bytes", side_effect=self.source_bytes), \
                patch.object(plan.subprocess, "check_output", return_value=b"") as diff:
            plan.check_evidence(self.manifest["tasks"][0], record, self.manifest,
                                self.baseline, self.profiles, self.profile_digest, self.root)
            argv = diff.call_args.args[0]
            self.assertEqual(argv[5:7], [self.manifest["planned_at"], self.revision])
        # Earlier implementation inputs stay required even when a later review
        # baseline already includes them. Advancing the baseline cannot waive them.
        with self.assertRaisesRegex(plan.PlanError, "omits changed runtime inputs"):
            self.verify_evidence(record, b"crates/cellar/earlier-input.rs\0")

    def test_dependency_order_covers_effects_and_harness(self):
        order = plan.ordered(self.manifest["tasks"])
        self.assertLess(order.index("CG-08"), order.index("CG-07"))
        self.assertLess(order.index("CG-14"), order.index("CG-13"))
        for tid in plan.PRIMITIVE_DEPENDENCIES:
            self.assertLess(order.index(tid), order.index("CG-17"))
        self.assertLess(order.index("CG-17"), order.index("CG-15"))
        self.assertLess(order.index("CG-17"), order.index("CG-16"))

    def test_primitive_task_and_release_dependencies_cannot_be_removed(self):
        saved = copy.deepcopy(self.manifest)
        self.manifest["tasks"] = [t for t in self.manifest["tasks"] if t["id"] != "CG-17"]
        with self.assertRaisesRegex(plan.PlanError, "Incomplete task inventory"):
            self.contract()
        for tid in ("CG-15", "CG-16"):
            self.manifest = copy.deepcopy(saved)
            task = next(t for t in self.manifest["tasks"] if t["id"] == tid)
            task["depends_on"].remove("CG-17")
            with self.subTest(task=tid), self.assertRaisesRegex(plan.PlanError, "must gate qualification and cutover"):
                self.contract()

    def test_disaster_rejects_memory_fallback_missing_mode_and_duplicate_store(self):
        for case, stores in plan.DISASTER_STORES.items():
            rows = [f"CG-13 RustFS {store} {mode}" for store in stores for mode in ("materialized", "extents")]
            plan.check_stores("\n".join(rows), case)
            for missing in ([], rows[:-1], rows + rows[:1], [row.replace("RustFS", "Memory") for row in rows]):
                with self.subTest(case=case, rows=missing), self.assertRaisesRegex(plan.PlanError, "store observations"):
                    plan.check_stores("\n".join(missing), case)

    def crash_fixture(self):
        binary = self.put(".cellar/process/runner", "fixture only")
        traces = []
        for mode in ("materialized", "extents"):
            for cut in sorted(plan.CRASH_CUTS):
                name = f"{mode}-{cut}"
                start = {"launch_id": name, "disk": name, "executable_sha256": binary["sha256"]}
                events = [dict(start, kind="started"),
                          dict(kind="held", launch_id=name, cut=cut, acknowledged_sha256="a"*64),
                          dict(kind="reaped", launch_id=name, signal=9),
                          dict(start, kind="reopened", launch_id=name+"-restart"),
                          dict(kind="verified", launch_id=name+"-restart", replayed_sha256="a"*64,
                               duplicate_callbacks=0, partial_admission=False, joined=True)]
                traces.append(self.put(f".cellar/process/{name}.json",
                                       dict(source_revision=self.revision, image_mode=mode, cut=cut,
                                            executable=binary, events=events)))
        return self.put(".cellar/process/matrix.json", dict(source_revision=self.revision, traces=traces))

    def test_process_cuts_require_owned_kill_retained_replay_and_join(self):
        record = dict(source_revision=self.revision, crash_cuts=self.crash_fixture())
        plan.check_crash_cuts(record, self.root)
        matrix = plan.read_json(self.root / record["crash_cuts"]["path"])
        original = plan.read_json(self.root / matrix["traces"][0]["path"])
        for index, field, value in [(1, "cut", "foreign"), (2, "signal", 15), (2, "launch_id", "other"),
                                    (3, "disk", "fresh"), (3, "executable_sha256", "d"*64),
                                    (4, "replayed_sha256", "e"*64), (4, "duplicate_callbacks", 1),
                                    (4, "partial_admission", True), (4, "joined", False)]:
            row = copy.deepcopy(original)
            row["events"][index][field] = value
            matrix["traces"][0] = self.put(".cellar/process/mutated.json", row)
            record["crash_cuts"] = self.put(".cellar/process/matrix.json", matrix)
            with self.subTest(field=field), self.assertRaises(plan.PlanError):
                plan.check_crash_cuts(record, self.root)
        matrix["traces"].pop(0)
        record["crash_cuts"] = self.put(".cellar/process/matrix.json", matrix)
        with self.assertRaisesRegex(plan.PlanError, "Missing process cuts"):
            plan.check_crash_cuts(record, self.root)

    def test_campaign_cases_require_current_clean_inputs_and_matching_profiles(self):
        self.git("init", "--quiet")
        self.put(".gitignore", ".cellar/\n")
        self.put(plan.PROFILE_MANIFEST, self.profiles)
        self.git("add", ".")
        self.git("commit", "--quiet", "-m", "Profile catalog")
        self.revision = self.git("rev-parse", "HEAD")
        self.profile_digest = plan.digest(self.root / plan.PROFILE_MANIFEST)
        record = dict(format=1, task_id="CG-15", source_revision=self.revision,
                      qualified_executable_sha256=self.executable, profiles=[])
        with patch.object(plan, "ROOT", self.root):
            for name, required in plan.PROFILE_CASES.items():
                record["profiles"] = [self.put(f".cellar/{pid}.json", self.profile_fixture(pid)[1])
                                      for pid in sorted(required)]
                with self.subTest(name=name):
                    plan.campaign_case(name, record)
                    with self.assertRaisesRegex(plan.PlanError, "Missing campaign profiles"):
                        plan.campaign_case(name, dict(record, profiles=record["profiles"][:-1]))
                    with self.assertRaisesRegex(plan.PlanError, "duplicate profile"):
                        plan.campaign_case(name, dict(record, profiles=record["profiles"] * 2))
            with self.assertRaisesRegex(plan.PlanError, "Wrong campaign task"):
                plan.campaign_case(plan.COVERAGE_CASE, record)
            with self.assertRaisesRegex(plan.PlanError, "Missing primitive coverage report"):
                plan.campaign_case(plan.HISTORY_CASE, record)
            with self.assertRaisesRegex(plan.PlanError, "source is not HEAD"):
                plan.campaign_case(plan.CRASH_CASE, dict(record, source_revision="b" * 40))
            plan.campaign_case(plan.CRASH_CASE, dict(record, crash_cuts=self.crash_fixture()))
            self.put(plan.PROFILE_MANIFEST, {})
            with self.assertRaisesRegex(plan.PlanError, "dirty"):
                plan.campaign_case(plan.CRASH_CASE, record)

    def test_release_cases_and_fault_qualification_dependency_cannot_be_removed(self):
        release = next(task for task in self.manifest["tasks"] if task["id"] == "CG-16")
        release["depends_on"].remove("CG-15")
        with self.assertRaisesRegex(plan.PlanError, "CG-15 must gate release qualification"):
            self.contract()
        release["depends_on"].append("CG-15")
        name = "release_evidence_single_source"
        release["test_cases"] = [case for case in release["test_cases"] if case["name"] != name]
        release["steps"] = [step for step in release["steps"] if name not in step["tests"]]
        with self.assertRaisesRegex(plan.PlanError, "incomplete required release qualification cases"):
            self.contract()

    def test_primitive_lifecycle_dependencies_cannot_be_removed(self):
        saved = copy.deepcopy(self.manifest)
        for dep in plan.PRIMITIVE_DEPENDENCIES:
            self.manifest = copy.deepcopy(saved)
            task = next(t for t in self.manifest["tasks"] if t["id"] == "CG-17")
            task["depends_on"].remove(dep)
            with self.subTest(dependency=dep), self.assertRaisesRegex(plan.PlanError, "compatibility requires"):
                self.contract()

    def test_primitive_family_case_cannot_be_removed_with_its_step(self):
        saved = copy.deepcopy(self.manifest)
        for name in plan.PRIMITIVE_CASES:
            self.manifest = copy.deepcopy(saved)
            task = next(t for t in self.manifest["tasks"] if t["id"] == "CG-17")
            task["test_cases"] = [c for c in task["test_cases"] if c["name"] != name]
            for step in task["steps"]:
                step["tests"] = [case for case in step["tests"] if case != name]
            task["steps"] = [step for step in task["steps"] if step["tests"]]
            task["invariants"] = sorted({inv for c in task["test_cases"] for inv in c["invariants"]})
            with self.subTest(case=name), self.assertRaisesRegex(plan.PlanError, "incomplete required primitive"):
                self.contract()

    def test_primitive_integration_owners_cannot_be_removed(self):
        saved = copy.deepcopy(self.manifest)
        for scope in plan.PRIMITIVE_INTEGRATION_SCOPE:
            self.manifest = copy.deepcopy(saved)
            task = next(t for t in self.manifest["tasks"] if t["id"] == "CG-17")
            task["scope"].remove(scope)
            with self.subTest(scope=scope), self.assertRaisesRegex(plan.PlanError, "missing primitive integration scope"):
                self.contract()

    def test_primitive_inventory_and_validator_outputs_cannot_be_removed(self):
        saved = copy.deepcopy(self.manifest)
        for output in plan.PRIMITIVE_CONTRACT_OUTPUTS:
            self.manifest = copy.deepcopy(saved)
            task = next(t for t in self.manifest["tasks"] if t["id"] == "CG-17")
            task["creates"].remove(output)
            with self.subTest(output=output), self.assertRaisesRegex(plan.PlanError, "missing primitive inventory/validator outputs"):
                self.contract()

    def test_cycle_refuses(self):
        self.manifest["tasks"][0]["depends_on"] = ["CG-16"]
        with self.assertRaisesRegex(plan.PlanError, "cycle"):
            self.contract()

    def test_unknown_dependency_refuses(self):
        self.manifest["tasks"][0]["depends_on"] = ["CG-99"]
        with self.assertRaisesRegex(plan.PlanError, "Unknown dependency"):
            self.contract()

    def test_duplicate_task_refuses(self):
        self.manifest["tasks"].append(copy.deepcopy(self.manifest["tasks"][0]))
        with self.assertRaises(plan.PlanError):
            self.contract()

    def test_done_without_evidence_refuses(self):
        self.manifest["tasks"][0]["status"] = "DONE"
        with self.assertRaisesRegex(plan.PlanError, "without evidence"):
            self.contract()

    def test_done_before_dependency_refuses(self):
        self.manifest["tasks"][1].update(status="DONE", evidence=["fake.json"])
        with self.assertRaisesRegex(plan.PlanError, "before dependency"):
            self.contract()

    def test_missing_case_oracle_refuses(self):
        self.manifest["tasks"][0]["test_cases"][0]["oracle"] = ""
        with self.assertRaisesRegex(plan.PlanError, "empty oracle"):
            self.contract()

    def test_uncovered_step_test_refuses(self):
        self.manifest["tasks"][0]["steps"][0]["tests"] = ["imaginary_test"]
        with self.assertRaisesRegex(plan.PlanError, "unknown step test"):
            self.contract()

    def test_profile_removal_or_disable_refuses(self):
        saved = copy.deepcopy(self.profiles)
        self.profiles["profiles"].pop()
        with self.assertRaisesRegex(plan.PlanError, "profile inventory"):
            self.contract()
        self.profiles = saved
        self.profiles["profiles"][0]["required"] = False
        with self.assertRaisesRegex(plan.PlanError, "disabled"):
            self.contract()

    def test_path_escape_and_symlink_refuse(self):
        with self.assertRaises(plan.PlanError):
            plan.within(self.root, "../outside")
        with tempfile.TemporaryDirectory() as outside:
            (self.root / "link").symlink_to(outside, target_is_directory=True)
            with self.assertRaises(plan.PlanError):
                plan.within(self.root, "link/secret")

    def test_duplicate_json_and_nan_refuse(self):
        for text in ('{"format":1,"format":2}', '{"metric":NaN}'):
            self.put("bad.json", text)
            with self.assertRaises(plan.PlanError):
                plan.read_json(self.root / "bad.json")

    def test_actual_reviewed_source_preflight(self):
        plan.preflight(self.baseline, plan.ROOT)

    def test_incorrect_excerpt_line_refuses(self):
        self.baseline["anchors"]["codec"]["line"] += 1
        with self.assertRaisesRegex(plan.PlanError, "Excerpt line differs"):
            plan.preflight(self.baseline, plan.ROOT)

    def test_source_drift_refuses(self):
        anchor = copy.deepcopy(self.baseline["anchors"]["identity"])
        content = (plan.ROOT / anchor["path"]).read_bytes()
        path = self.root / anchor["path"]
        path.parent.mkdir(parents=True)
        path.write_bytes(content + b"\n// changed\n")
        baseline = {"source_revision": self.revision, "anchors": {"identity": anchor}}
        with patch.object(plan, "git_bytes", return_value=content), self.assertRaisesRegex(plan.PlanError, "Source drift"):
            plan.preflight(baseline, self.root)

    def test_evidence_accepts_complete_exact_test_records(self):
        self.assertEqual(self.verify_evidence(self.evidence())["source_revision"], self.revision)

    def test_evidence_package_selector_is_bound_to_revision(self):
        self.host_package = "cellar"
        before_rename = self.evidence()
        self.assertEqual(self.verify_evidence(before_rename)["source_revision"], self.revision)
        self.host_package = "cellar-main"
        with self.assertRaisesRegex(plan.PlanError, "Missing required command evidence"):
            self.verify_evidence(before_rename)
        self.assertEqual(self.verify_evidence(self.evidence())["source_revision"], self.revision)

    def test_old_commands_must_match_the_tested_revision_toolchain(self):
        self.toolchain = "1.98.1"
        with patch.dict(self.manifest, toolchain=self.toolchain):
            record = self.evidence()
        self.assertEqual(self.verify_evidence(record)["source_revision"], self.revision)
        with self.assertRaisesRegex(plan.PlanError, "Missing required command evidence"):
            self.verify_evidence(self.evidence())

    def test_plan_rejects_toolchain_drift(self):
        self.manifest["toolchain"] = "1.98.1"
        with self.assertRaisesRegex(plan.PlanError, "CI/toolchain"):
            self.contract()

    def test_missing_command_evidence_refuses(self):
        record = self.evidence()
        record["commands"].pop()
        with self.assertRaisesRegex(plan.PlanError, "Missing required command"):
            self.verify_evidence(record)

    def test_zero_selected_or_ignored_test_refuses(self):
        for text in ("test result: ok. 0 passed; 0 failed; 0 ignored;", "test result: ok. 0 passed; 0 failed; 1 ignored;"):
            record = self.evidence()
            run = next(x for x in record["commands"] if "--exact" in x["argv"])
            item = self.put(run["output"], text)
            run["sha256"] = item["sha256"]
            with self.assertRaisesRegex(plan.PlanError, "Case did not pass"):
                self.verify_evidence(record)

    def test_false_inventory_refuses(self):
        record = self.evidence()
        run = next(x for x in record["commands"] if x["argv"][-1] == "--list")
        item = self.put(run["output"], "some_other_test: test\n")
        run["sha256"] = item["sha256"]
        with self.assertRaisesRegex(plan.PlanError, "absent from inventory"):
            self.verify_evidence(record)

    def test_tampered_log_or_failed_exit_refuses(self):
        record = self.evidence()
        (self.root / record["commands"][0]["output"]).write_text("tampered")
        with self.assertRaisesRegex(plan.PlanError, "hash mismatch"):
            self.verify_evidence(record)
        record = self.evidence()
        record["commands"][0]["exit_code"] = 1
        with self.assertRaisesRegex(plan.PlanError, "Failed/unconfirmed"):
            self.verify_evidence(record)

    def test_missing_or_wrong_source_input_refuses(self):
        record = self.evidence()
        record["source_inputs"].pop()
        with self.assertRaisesRegex(plan.PlanError, "omits source inputs"):
            self.verify_evidence(record)
        record = self.evidence()
        record["source_inputs"][0]["sha256"] = "0" * 64
        with self.assertRaisesRegex(plan.PlanError, "Source hash mismatch"):
            self.verify_evidence(record)

    def test_unrecorded_changed_runtime_source_refuses(self):
        with self.assertRaisesRegex(plan.PlanError, "changed runtime inputs"):
            self.verify_evidence(self.evidence(), b"crates/unrecorded.rs\0")

    def test_release_rejects_ambiguous_evidence(self):
        self.manifest["tasks"][-1]["evidence"] = ["first.json", "second.json"]
        with self.assertRaisesRegex(plan.PlanError, "one unambiguous"):
            self.contract()

    def test_exact_pass_rejects_concatenated_failed_or_ignored_runs(self):
        log = "test selected ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored;\n"
        for extra in ("test other ... ignored\n", "test result: FAILED. 0 passed; 1 failed; 0 ignored;\n", log):
            with self.subTest(extra=extra), self.assertRaises(plan.PlanError):
                plan.check_exact_pass(extra + log, "selected")

    def test_release_commands_repeat_every_exact_case(self):
        commands = plan.commands_for(self.manifest["tasks"][-1], self.manifest, self.host_package)
        selected = {x[x.index("--exact") - 1] for x in commands if "--exact" in x}
        expected = {c["name"] for task in self.manifest["tasks"] for c in task["test_cases"]}
        self.assertEqual(selected, expected)
        self.assertIn(["python3", "tools/docs/check.py"], commands)
        self.assertIn(["cargo", f"+{self.manifest['toolchain']}", "check", "-p", "cellar-main",
                       "-p", "cellar-python", "--no-default-features", "--lib", "--locked"], commands)
        self.assertIn(["cargo", f"+{self.manifest['toolchain']}", "test", "-p", "cellar-axum",
                       "--no-default-features", "--locked"], commands)
        self.assertIn(["python3", "tools/multi-raft/primitive_coverage.py", "check-catalog"], commands)
        self.assertIn(["python3", "tools/multi-raft/primitive_coverage.py", "audit-exports"], commands)

    def test_named_passes_cannot_waive_primitive_report_in_any_acceptance_gate(self):
        for tid in ("CG-17", "CG-15", "CG-16"):
            task = next(task for task in self.manifest["tasks"] if task["id"] == tid)
            record = self.evidence(task)
            record["qualified_executable_sha256"] = self.executable
            if tid in ("CG-15", "CG-16"):
                # This test isolates the final evidence gate after the existing
                # profile validator; the profile oracles have separate fixtures.
                record["profiles"] = [self.put(f"profile-{profile['id']}.json", {"profile_id": profile["id"]})
                                      for profile in self.profiles["profiles"] if profile["required"]]
            with self.subTest(task=tid), \
                    patch.object(plan, "git_bytes", side_effect=self.source_bytes), \
                    patch.object(plan.subprocess, "check_output", return_value=b""), \
                    patch.object(plan, "check_profile", return_value={}), \
                    self.assertRaisesRegex(plan.PlanError, "Missing primitive coverage report"):
                plan.check_evidence(task, record, self.manifest, self.baseline,
                                    self.profiles, self.profile_digest, self.root)

    def test_outer_acceptance_reads_contracts_at_source_and_refuses_partial_inventory(self):
        record = self.evidence(next(task for task in self.manifest["tasks"] if task["id"] == "CG-17"))
        record["primitive_coverage"] = self.put("report.json", {"format": 1, "status": "acceptance"})

        def frozen_contract(root, revision, path):
            self.assertEqual(revision, self.revision)
            self.assertIn(path, plan.PRIMITIVE_CONTRACT_FILES)
            if path.endswith("primitive-inventory.json"):
                inventory = plan.read_json(plan.ROOT / path)
                return json.dumps(dict(inventory, status="partial")).encode()
            return (plan.ROOT / path).read_bytes()

        with patch.object(plan, "git_bytes", side_effect=frozen_contract), \
                self.assertRaisesRegex(plan.PlanError, "Primitive coverage refused: Primitive API inventory is incomplete"):
            plan.check_primitive_evidence(record, self.manifest, self.root)

    def test_release_matrix_follows_frozen_inventory(self):
        spec = importlib.util.spec_from_file_location("primitive_coverage",
                                                      plan.ROOT / "tools/multi-raft/primitive_coverage.py")
        verifier = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(verifier)
        contracts = {Path(path).name: (plan.ROOT / path).read_bytes() for path in plan.PRIMITIVE_CONTRACT_FILES}
        inventory = verifier.load_contracts(contracts, plan.PRIMITIVE_CASES)
        cells = dict(verifier.cells(inventory))
        counts = {"entries": len(inventory["entries"]), "covered_cells": len(cells)}
        result = plan.release_capabilities(verifier, contracts, plan.PRIMITIVE_CASES, counts)
        self.assertEqual(set(result["contracts_sha256"]), set(contracts))
        self.assertEqual({row["id"] for row in result["matrix"]}, set(cells))
        for row in result["matrix"]:
            entry, scenario, case, configuration, faults = cells[row["id"]]
            self.assertEqual((row["entry"], row["family"], row["scenario"], row["case"],
                              row["configuration"], row["faults"]),
                             (entry["id"], entry["family"], scenario, case, configuration, sorted(faults)))
        json.dumps(result, allow_nan=False)
        for key in counts:
            with self.assertRaisesRegex(plan.PlanError, "Incomplete primitive release matrix"):
                plan.release_capabilities(verifier, contracts, plan.PRIMITIVE_CASES, {**counts, key: counts[key] - 1})

    def test_complete_profile_matrix_passes(self):
        self.verify_profile(*self.profile_fixture())

    def test_profile_source_binary_or_config_drift_refuses(self):
        for field, value in (("source_revision", "d" * 40), ("executable_sha256", "d" * 64), ("profiles_sha256", "d" * 64)):
            profile, report = self.profile_fixture()
            report[field] = value
            with self.assertRaises(plan.PlanError):
                self.verify_profile(profile, report)

    def test_rehashed_topology_or_faults_cannot_reuse_verification(self):
        for role in ("topology", "fault_schedule"):
            profile, report = self.profile_fixture()
            self.edit_artifact(report, role, lambda item: item.update(other_run=True))
            with self.subTest(role), self.assertRaisesRegex(plan.PlanError, "History verification used another"):
                self.verify_profile(profile, report)

    def test_boolean_and_float_cannot_alias_integer_cohort_keys(self):
        for field in ("repetition", "occupancy"):
            for value in (True, 1.0):
                profile, report = self.profile_fixture()
                self.edit_artifact(report, "measurements", lambda obj: obj["cohorts"][0].update({field: value}))
                with self.subTest(field, value=value), self.assertRaisesRegex(plan.PlanError, "Invalid cohort identity"):
                    self.verify_profile(profile, report)

    def test_missing_or_duplicate_cohort_refuses(self):
        for mutate in (lambda x: x["cohorts"].pop(), lambda x: x["cohorts"].append(copy.deepcopy(x["cohorts"][0]))):
            profile, report = self.profile_fixture()
            self.edit_artifact(report, "measurements", mutate)
            with self.assertRaisesRegex(plan.PlanError, "cohort"):
                self.verify_profile(profile, report)

    def test_short_or_wrong_population_cohort_refuses(self):
        for field, value in (("measured_seconds", 1), ("cells", 1), ("nodes", 1), ("source_revision", "d" * 40), ("executable_sha256", "d" * 64)):
            profile, report = self.profile_fixture()
            self.edit_artifact(report, "measurements", lambda x: x["cohorts"][0].update({field: value}))
            with self.assertRaises(plan.PlanError):
                self.verify_profile(profile, report)

    def test_numeric_failure_negative_boolean_or_nan_refuses(self):
        for value in (1, -1, True, float("nan")):
            profile, report = self.profile_fixture()
            report["metrics"]["lost_acknowledged_effects"] = value
            with self.assertRaises(plan.PlanError):
                self.verify_profile(profile, report)

    def test_better_aggregate_cannot_hide_slow_cohort(self):
        profile, report = self.profile_fixture()
        def slow(measured):
            row = next(x for x in measured["cohorts"] if x["variant"] == "replacement" and x["occupancy"] == 64)
            row["metrics"]["p99_ms"] = 400
            row["metrics"]["p99_ratio_to_occupancy1"] = 2
        self.edit_artifact(report, "measurements", slow)
        with self.assertRaisesRegex(plan.PlanError, "worst cohort"):
            self.verify_profile(profile, report)

    def test_ratio_must_match_control_and_nonzero_denominator(self):
        profile, report = self.profile_fixture()
        self.edit_artifact(report, "measurements", lambda x: x["cohorts"][0]["metrics"].update(p99_ms=0))
        with self.assertRaisesRegex(plan.PlanError, "denominator"):
            self.verify_profile(profile, report)

    def test_safety_failure_in_control_or_historical_cohort_refuses(self):
        for variant in ("replacement", "historical"):
            profile, report = self.profile_fixture()
            def lose(measured):
                row = next(x for x in measured["cohorts"] if x["variant"] == variant and x["occupancy"] == 1)
                row["metrics"]["lost_acknowledged_effects"] = 1
            self.edit_artifact(report, "measurements", lose)
            with self.assertRaisesRegex(plan.PlanError, "worst cohort"):
                self.verify_profile(profile, report)

    def test_independent_hosts_cannot_be_faked_by_container_count(self):
        profile, report = self.profile_fixture("independent_domain_loss")
        self.verify_profile(profile, report)
        self.edit_artifact(report, "topology", lambda x: [n.update(physical_host="same-host") for n in x["nodes"]])
        with self.assertRaisesRegex(plan.PlanError, "independent hosts"):
            self.verify_profile(profile, report)

    def test_verification_must_bind_actual_ledger(self):
        profile, report = self.profile_fixture()
        self.edit_artifact(report, "verification", lambda x: x.update(ledger_sha256="d" * 64))
        with self.assertRaisesRegex(plan.PlanError, "another ledger"):
            self.verify_profile(profile, report)

    def test_verification_cannot_omit_artifact(self):
        profile, report = self.profile_fixture()
        del report["artifacts"]["fault_schedule"]
        with self.assertRaisesRegex(plan.PlanError, "Missing profile artifact"):
            self.verify_profile(profile, report)

    def test_brief_labels_unimplemented_target_and_exact_commands(self):
        self.put(plan.HOST_MANIFEST, '[package]\nname = "cellar-main"\n')
        text = plan.brief(self.manifest["tasks"][0], self.manifest, self.baseline, self.root)
        self.assertIn("PLANNED OUTPUT, currently absent", text)
        self.assertIn("-p cellar-main --test native_cell_groups_contracts", text)
        self.assertIn("--exact --test-threads=1", text)
        self.assertIn("A plan-only result is not DONE", text)

    def test_release_covers_all_executable_paths_and_plan_only_commits(self):
        self.git("init", "--quiet")
        inputs = ["crates/lib.rs", "examples/main.rs", "vendor/lib.rs", ".cargo/config.toml", "build.rs",
                  "rust-toolchain.toml", "docs/api.md", "future-runtime-input.txt"]
        for name in inputs + plan.PRIMITIVE_CONTRACT_FILES + plan.RELEASE_VALIDATION_FILES + ["plans/status.json", "docs/design/status.json"]:
            self.put(name, "original\n")
        self.git("add", ".")
        self.git("commit", "--quiet", "-m", "Synthetic validator fixture")
        revision = self.git("rev-parse", "HEAD")
        plan.require_release_inputs(self.root, revision)
        self.put("plans/status.json", "updated plan\n")
        self.put("docs/design/status.json", "updated plan\n")
        plan.require_release_inputs(self.root, revision)
        self.git("add", "plans", "docs/design")
        self.git("commit", "--quiet", "-m", "Plan-only status")
        plan.require_release_inputs(self.root, revision)
        for name in inputs:
            self.put(name, "changed\n")
            with self.assertRaisesRegex(plan.PlanError, "dirty"):
                plan.require_release_inputs(self.root, revision)
            self.put(name, "original\n")
        for name in plan.RELEASE_VALIDATION_FILES:
            self.put(name, "changed release validation input\n")
            with self.assertRaisesRegex(plan.PlanError, "release validation inputs are dirty"):
                plan.require_release_inputs(self.root, revision)
            self.put(name, "original\n")
        contract = plan.PRIMITIVE_CONTRACT_FILES[0]
        self.put(contract, "changed contract\n")
        with self.assertRaisesRegex(plan.PlanError, "primitive contracts are dirty"):
            plan.require_release_inputs(self.root, revision)
        self.put(contract, "original\n")
        self.put("examples/main.rs", "changed\n")
        self.git("add", "examples")
        self.git("commit", "--quiet", "-m", "Changed executable")
        with self.assertRaisesRegex(plan.PlanError, "differ from qualified"):
            plan.require_release_inputs(self.root, revision)


    def test_release_envelope_uses_validated_task_and_profile_evidence_at_one_source(self):
        package = self.root / plan.PACKAGE_PATH
        self.git("init", "--quiet")
        self.put(".gitignore", ".cellar/\n")
        paths = {anchor["path"] for anchor in self.baseline["anchors"].values()}
        paths.update(f'crates/cellar/tests/{task["test_target"]}.rs' for task in self.manifest["tasks"])
        for task in self.manifest["tasks"]:
            for path in task["scope"]:
                if path.endswith("/"):
                    (self.root / path).mkdir(parents=True, exist_ok=True)
                else:
                    paths.add(path)
        paths.update(plan.PRIMITIVE_CONTRACT_FILES)
        for path in paths:
            self.put(path, path)
        self.put("rust-toolchain.toml", (plan.ROOT / "rust-toolchain.toml").read_text())
        for path in (plan.SDK_WORKFLOW, plan.HOST_MANIFEST):
            self.put(path, self.source_bytes(self.root, self.revision, path).decode())
        self.put((plan.PACKAGE_PATH / "baseline.json").as_posix(), self.baseline)
        self.put((plan.PACKAGE_PATH / "plan.py").as_posix(), "validator test fixture\n")
        self.git("add", ".")
        self.git("commit", "--quiet", "-m", "Runtime inputs")
        self.manifest["planned_at"] = self.git("rev-parse", "HEAD")
        self.put(plan.TASK_MANIFEST, self.manifest)
        self.profile_digest = self.put(plan.PROFILE_MANIFEST, self.profiles)["sha256"]
        self.git("add", ".")
        self.git("commit", "--quiet", "-m", "Freeze qualification contract")
        self.revision = self.git("rev-parse", "HEAD")
        executables = {role: self.put(f".cellar/bin/{role}", role) for role in
                       ("release_test", "deployment", "primitive_test")}
        self.executable = executables["deployment"]["sha256"]
        profile_items = {}
        for profile in self.profiles["profiles"]:
            pid = profile["id"]
            _, report = self.profile_fixture(pid)
            profile_items[pid] = self.put(f".cellar/profiles/{pid}.json", report)
        primitive_report = self.put(".cellar/primitive-report.json", {"validator_fixture_only": True})
        for task in self.manifest["tasks"]:
            record = self.evidence(task)
            if task["id"] == "CG-13":
                record["profiles"] = [profile_items["rustfs_disaster"]]
                record["qualified_executable_sha256"] = self.executable
            if task["id"] in {"CG-15", "CG-16"}:
                record["profiles"] = list(profile_items.values())
                record["crash_cuts"] = self.crash_fixture()
                record["qualified_executable_sha256"] = self.executable
                record["primitive_test_executable_sha256"] = "e" * 64
            if task["id"] == "CG-16":
                record.update(executables=executables, executable_sha256=executables["release_test"]["sha256"],
                              primitive_test_executable_sha256=executables["primitive_test"]["sha256"])
            if task["id"] in {"CG-15", "CG-16", "CG-17"}:
                record["primitive_coverage"] = primitive_report
            record_path = f'.cellar/task-{task["id"]}.json'
            item = self.put(record_path, record)
            task.update(status="DONE", evidence=[record_path])
            if task["id"] == "CG-16":
                release_path, release_record, release_hash = record_path, record, item["sha256"]

        self.put(plan.TASK_MANIFEST, self.manifest)

        def verify_primitive(record, manifest, root):
            # The primitive verifier has its own full acceptance/negative suite.
            # This fixture isolates the verifier boundary from runtime evidence.
            self.assertEqual(record["source_revision"], self.revision)
            self.assertEqual(manifest, self.manifest)
            plan.artifact(root, record["primitive_coverage"])
            return {"entries": 38, "covered_cells": 6560}

        def release():
            manifest, _, _, stats, evidence = plan.validate(package, self.root)
            return plan.release_envelope(self.root, manifest, stats, evidence)

        with patch.object(plan, "check_primitive_evidence", side_effect=verify_primitive):
            envelope = release()
            self.assertEqual(envelope["source_revision"], self.revision)
            self.assertEqual(envelope["accepted_tasks"], 17)
            self.assertEqual(envelope["limitations"], release_record["limitations"])
            self.assertEqual(envelope["test_executable_sha256"], executables["release_test"]["sha256"])
            self.assertEqual(envelope["task_record_sha256"], release_hash)
            self.assertEqual(envelope["qualified_executable_sha256"], self.executable)
            self.assertEqual(envelope["profiles_sha256"], self.profile_digest)
            self.assertEqual(envelope["primitive_coverage"]["report_sha256"], primitive_report["sha256"])
            self.assertEqual(envelope["primitive_coverage"]["covered_cells"], 6560)
            self.assertEqual(set(envelope["profiles"]), plan.PROFILE_IDS)
            self.assertEqual(envelope["profiles"]["rustfs_disaster"]["report_sha256"],
                             profile_items["rustfs_disaster"]["sha256"])
            independent = envelope["profiles"]["independent_domain_loss"]
            self.assertEqual(independent["topology"], {"kind": "independent_hosts", "nodes": 5,
                                                       "physical_hosts": 5, "failure_domains": 3})
            self.assertEqual(independent["report_sha256"], profile_items["independent_domain_loss"]["sha256"])
            self.assertEqual(envelope["profiles"]["soak_24h"]["minimum_candidate_duration_seconds"], 86400)
            self.assertNotIn(".cellar", json.dumps(envelope))

            validated = plan.validate(package, self.root)
            with patch.object(plan, "ROOT", self.root), patch.object(plan, "validate", return_value=validated):
                with patch.object(plan.sys, "argv", ["plan.py", "release", "--json"]), patch("builtins.print") as printed:
                    self.assertEqual(plan.main(), 0)
                    self.assertEqual(json.loads(printed.call_args.args[0]), envelope)
                with patch.object(plan.sys, "argv", ["plan.py", "release"]), patch("builtins.print") as printed:
                    self.assertEqual(plan.main(), 0)
                    printed.assert_called_once_with(
                        f"Release evidence verified for {self.revision}; only the recorded topology/load envelope is qualified.")

            self.put(executables["deployment"]["path"], "changed binary")
            with self.assertRaisesRegex(plan.PlanError, "Artifact hash mismatch"):
                release()
            self.put(executables["deployment"]["path"], "deployment")
            no_tests = copy.deepcopy(release_record)
            axum = next(run for run in no_tests["commands"] if run["argv"][2:5] == ["test", "-p", "cellar-axum"])
            observed = self.put(".cellar/no-axum-tests.log", "test result: ok. 0 passed; 0 failed; 0 ignored; 0 filtered out; finished in 0.00s\n")
            axum.update(output=observed["path"], sha256=observed["sha256"])
            self.put(release_path, no_tests)
            with self.assertRaisesRegex(plan.PlanError, "Release regression did not pass tests"):
                release()

            incomplete = copy.deepcopy(release_record)
            incomplete["profiles"].remove(profile_items["independent_domain_loss"])
            self.put(release_path, incomplete)
            with self.assertRaisesRegex(plan.PlanError, "Missing required profile evidence"):
                release()

            foreign = plan.read_json(self.root / profile_items["independent_domain_loss"]["path"])
            foreign["source_revision"] = "f" * 40
            incomplete["profiles"].append(self.put(".cellar/foreign-profile.json", foreign))
            self.put(release_path, incomplete)
            with self.assertRaisesRegex(plan.PlanError, "Profile source differs from release source"):
                release()

            self.put(release_path, release_record)
            self.manifest["tasks"][-1]["test_cases"][0]["oracle"] = "A weaker release requirement"
            self.put(plan.TASK_MANIFEST, self.manifest)
            with self.assertRaisesRegex(plan.PlanError, "task contracts differ from qualified source"):
                release()


if __name__ == "__main__":
    unittest.main()
