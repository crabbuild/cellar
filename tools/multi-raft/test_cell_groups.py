# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Qualification campaigns preserve provenance and report their actual scope."""

import contextlib
import io
import json
import os
import runpy
from pathlib import Path
import subprocess
import socket
import sys
import tempfile
import unittest
from unittest.mock import patch

import cell_groups
from test_named_service_evidence import service_windows


def queue_observations(per_queue_in_flight=1):
    return [{"extents": extents, "realRustFS": True,
             "steadyMessages": 512, "archiveOutageMessages": 16,
             "uniqueMessageIds": 528, "delivered": 528,
             "producers": 4, "queues": 2, "batchMessages": 8,
             "ordinarySlots": 8, "ordinaryBytes": 131072, "callbackSlots": 2,
             "inFlightRequests": 2 * per_queue_in_flight,
             "perQueueInFlight": per_queue_in_flight,
             "peakInFlightRequests": 2 * per_queue_in_flight,
             "elapsedMs": 1000} for extents in [False, True]]


class SqlCampaignTests(unittest.TestCase):
    def campaign(self, fault=None, suite="ordinary-sql-bindings", keep_going=False, stock_target=False):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            target, cases, _, _ = cell_groups.SUITES[suite]
            # A Cargo fork keeps test executables in its build directory, apart
            # from the binaries that CARGO_BIN_EXE_* names in the target directory.
            executable = root / f"build/debug/build/cellule/0123456789abcdef/out/{target}-abcdef"
            executable.parent.mkdir(parents=True)
            executable.write_bytes(b"test executable fixture")
            binaries = root / ("stock-target" if stock_target else "target")
            cli = binaries / "debug/cellule"
            cli.parent.mkdir(parents=True)
            cli.write_bytes(b"SQL CLI fixture")
            if suite in ("cg13-recovery", "managed-foca-disaster"):
                (cli.parent / "cellule-perf-cell-group").write_bytes(b"cold operator fixture")
            output = root / "evidence"
            executed = []
            observed_prefixes = []

            def run(argv, **kwargs):
                if argv[0] == "git":
                    return subprocess.CompletedProcess(argv, 0, "")
                self.assertEqual(argv[0], "cargo")
                if "metadata" in argv:
                    if stock_target:
                        # Stock Cargo reports the target directory the runner exports.
                        self.assertEqual(kwargs["env"]["CARGO_TARGET_DIR"], str(binaries))
                    return subprocess.CompletedProcess(
                        argv, 0, json.dumps({"target_directory": str(binaries)}))
                self.assertEqual(argv[argv.index("--test") + 1], target)
                package, features = cell_groups.ADAPTER_PACKAGES.get(suite, ("cellule", None))
                if suite in ("binding-settlement", "binding-settlement-output-loss"):
                    features = "qualification-sql-reply-loss"
                self.assertEqual(argv[argv.index("-p") + 1], package)
                self.assertEqual(argv[argv.index("--features") + 1] if features else None,
                                 features)
                selection = argv[argv.index("--") + 1]
                env = kwargs["env"]
                if suite in ("native-docker", "controller-provider", "provider-journals", "binding-capacity", "binding-ack-recovery", "binding-settlement-output-loss", "binding-settlement", "binding-settlement-diagnostic", "live-binding-recovery", "ordinary-sql-bindings", "ordinary-kv-bindings", "ordinary-alarms", "ordinary-workflows", "workflow-lifecycle", "workflow-deletion", "queue-transfer-identity", "ordinary-event-stream", "ordinary-filesystem", "filesystem-conformance", "ordinary-blob", "ordinary-cache", "external-payload-recovery", "filesystem-disaster", "immutable-payloads", "queue-primitives", "auxiliary-streams", "shared-websockets", "shared-worker-loader", "javascript-websockets", "python-websockets", "shared-tcp-sockets"):
                    self.assertEqual(env["CARGO_PROFILE_TEST_OPT_LEVEL"], "1")
                    self.assertEqual(env["CARGO_PROFILE_TEST_DEBUG_ASSERTIONS"], "true")
                    self.assertEqual(env["CARGO_PROFILE_TEST_OVERFLOW_CHECKS"], "true")
                # libtest refuses a repeated flag before selecting any test.
                self.assertLessEqual(argv.count("--show-output"), 1)
                prefix = f"Running test ({executable})\n"
                if selection == "--list":
                    return subprocess.CompletedProcess(
                        argv, 0, prefix + "\n".join(f"{case}: test" for case in cases)
                    )
                if suite == "queue-primitives":
                    self.assertEqual("--nocapture" in argv,
                                     selection in ("rustfs_queue_load_preserves_acknowledged_messages",
                                                   "rustfs_queue_four_in_flight_preserves_acknowledged_messages"))
                if suite == "foca-availability":
                    self.assertIn("--show-output", argv)
                    self.assertNotIn("--nocapture", argv)
                if suite in ("native-docker", "controller-provider", "ordinary-filesystem", "filesystem-conformance", "named-bindings", "workflow-deletion", "provider-journals", "binding-capacity", "binding-ack-recovery", "binding-settlement-output-loss", "binding-settlement", "binding-settlement-diagnostic", "live-binding-recovery", "ordinary-kv-bindings", "ordinary-alarms", "ordinary-workflows", "workflow-lifecycle", "auxiliary-streams", "shared-websockets", "shared-worker-loader", "javascript-websockets", "python-websockets", "shared-tcp-sockets", cell_groups.KV_PAYLOAD_SUITE):
                    self.assertIn("--show-output", argv)
                    self.assertNotIn("--nocapture", argv)
                if suite in ("managed-foca-recovery", "ordinary-sql-bindings", "ordinary-kv-bindings", "queue-primitives"):
                    retained = Path(env[{"managed-foca-recovery": "CELLULE_RAFT_OPERATOR_CLI", "ordinary-sql-bindings": "CELLULE_CELL_GROUPS_SQL_CLI", "ordinary-kv-bindings": "CELLULE_CELL_GROUPS_KV_CLI", "queue-primitives": "CELLULE_CELL_GROUPS_QUEUE_CLI"}[suite]])
                    self.assertEqual(retained, output / "cellule")
                    self.assertNotEqual(retained, cli)
                    self.assertEqual(retained.read_bytes(), b"SQL CLI fixture")
                executed.append(selection)
                observed_prefixes.append(env["CELLULE_CELL_GROUPS_RUSTFS_PREFIX"])
                if fault == "tamper":
                    retained.write_bytes(b"changed after capture")
                body = ("test result: ok. 0 passed; 0 failed; 0 ignored;\n" if fault == "zero"
                        else f"test {selection} ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored;\n")
                if selection == cell_groups.named_service_evidence.RUSTFS_CASE and not fault:
                    body = service_windows() + body
                if selection in ("rustfs_queue_load_preserves_acknowledged_messages",
                                 "rustfs_queue_four_in_flight_preserves_acknowledged_messages"):
                    per_queue = 2 if "four_in_flight" in selection else 1
                    body = "".join("QUEUE_LOAD " + json.dumps(value) + "\n"
                                   for value in queue_observations(per_queue)) + body
                if selection in cell_groups.NAMED_BINDING_CASES and fault != "zero":
                    recovery = str(cell_groups.NAMED_BINDING_CASES[selection]).lower()
                    body = "".join(
                        f"named binding configuration recovery={recovery} extents={str(mode).lower()} source={policy}: PASS\n"
                        for mode in (False, True) for policy in ("Quorum", "S3")
                    ) + body
                if suite == "ordinary-cache" and fault != "zero":
                    body = "".join(
                        f"CG17_CACHE_PROFILE extents={mode} minimum={minimum} "
                        "real_rustfs=true callbacks=6 cells=2 PASSED\n"
                        for mode in ("false", "true") for minimum in ("Quorum", "S3")
                    ) + body
                if suite == cell_groups.KV_PAYLOAD_SUITE and fault != "zero":
                    profiles = [
                        f"KV {profile} RustFS=true extents={extents} Axum=false: PASS\n"
                        for profile in cell_groups.KV_PAYLOAD_PROFILES[selection]
                        for extents in ("false", "true")
                    ]
                    body = "".join(profiles[:-1] if fault == "profile" else profiles) + body
                return subprocess.CompletedProcess(argv, 0, prefix + body)

            def git(argv, **kwargs):
                return "a" * 40 + "\n" if "rev-parse" in argv else b""

            remote = {"owner": "cellule-multi-raft-" + "a" * 16,
                      "profile": "cellule-multi-raft-fixture",
                      "endpoint": "http://127.0.0.1:1234"}
            credentials = {"RUSTFS_ACCESS_KEY": "access-fixture",
                           "RUSTFS_SECRET_KEY": "secret-fixture"}
            argv = ["cell_groups.py", "--suite", suite,
                    "--backend", str(root / "backend"), "--output", str(output)]
            if stock_target:
                argv.extend(["--target-directory", str(binaries)])
            if keep_going:
                argv.append("--keep-going")
            report = io.StringIO()
            with (patch.object(sys, "argv", argv),
                  patch.object(cell_groups, "backend", return_value=(remote, credentials)),
                  patch.object(cell_groups, "sources", return_value=[]),
                  patch.object(cell_groups, "probe", return_value={"fixture": True}) as probe,
                  patch.object(cell_groups, "docker_configuration", return_value={
                      "context": "colima-cellule-multi-raft-fixture",
                      "socket": "/owned/docker.sock", "image": "sha256:" + "b" * 64}),
                  patch.object(cell_groups.subprocess, "check_output", side_effect=git),
                  patch.object(cell_groups.subprocess, "run", side_effect=run),
                  contextlib.redirect_stdout(report)):
                if fault:
                    with self.assertRaises(RuntimeError):
                        cell_groups.main()
                else:
                    cell_groups.main()
            record = json.loads((output / "record.json").read_text())
            if suite == "foca-fleet":
                self.assertTrue(probe.call_args.kwargs["versioned"])
                self.assertEqual(target, "native_node")
                self.assertIn("Lease-authorized Fleet", record["limitations"])
                self.assertNotIn("three-voter", record["limitations"])
                self.assertEqual(cases, (
                    "node_discovery::rustfs_node_owns_fleet_discovery_rotation_fallback_and_shutdown",
                    "node_discovery::rustfs_lease_discovery_replaces_a_crashed_writer_at_the_same_address"))
            if suite == "foca-availability":
                self.assertTrue(probe.call_args.kwargs["versioned"])
                self.assertNotIn("three-voter", record["limitations"])
                self.assertIn("foreground client", record["limitations"])
                if not fault:
                    saved = record["service_windows"]
                    ledger = output / saved["path"]
                    self.assertEqual(saved["sha256"], cell_groups.sha(ledger))
                    self.assertEqual(saved["records"], 36)
                    self.assertEqual(json.loads(ledger.read_text())["summary"], saved["summary"])
                    self.assertEqual(saved["summary"]["Generated"]["completed"], 144)
                elif fault == "windows":
                    self.assertNotIn("service_windows", record)
                    self.assertEqual(record["evidence_failures"][0]["case"],
                                     cell_groups.named_service_evidence.RUSTFS_CASE)
                self.assertIn("service_registration::sdk::rustfs_generated_client_follows_live_scale_out_and_withdrawal",
                              cases)
                self.assertIn("service_registration::sdk::rotation::rustfs_caller_rotation_and_revocation_preserve_admitted_work",
                              cases)
                self.assertIn("service_registration::sdk::named::rustfs_named_calls_verify_each_route_under_concurrent_selection",
                              cases)
                self.assertIn("service_registration::sdk::readers::rustfs_independent_readers_verify_named_rpc_through_scale_and_fallback",
                              cases)
                self.assertIn("service_registration::application::rustfs_heartbeat_renews_through_two_unavailable_writers",
                              cases)
                self.assertIn("service_registration::application::rustfs_bounded_grants_reject_a_dial_across_independent_revocation",
                              cases)
                self.assertIn("service_registration::application::relay::rustfs_service_relay_confirms_signed_boot_and_rejects_revoked_reader",
                              cases)
                self.assertIn("service_registration::application::rustfs_heartbeat_cutover_and_rollback_fence_delayed_writers",
                              cases)
                self.assertIn("service_registration::application::rustfs_foreground_heartbeat_handoff_checks_remote_epoch_and_offline_rollback",
                              cases)
            self.assertEqual(record["target_directory"], str(binaries))
            self.assertEqual(record["cargo_environment"].get("CARGO_TARGET_DIR"),
                             str(binaries) if stock_target else os.environ.get("CARGO_TARGET_DIR"))
            if suite in ("cg13-recovery", "cg15-reclaim"):
                plan = runpy.run_path(str(cell_groups.ROOT / "tools/multi-raft/release/plan.py"))
                disaster = suite == "cg13-recovery"
                self.assertEqual(set(cases), set(plan["DISASTER_STORES"]) if disaster else {plan["RECLAIM_CASE"]})
                self.assertEqual("managed_recovery_operator" in record, disaster)
                for entry, case in zip(record["commands"][1:], cases):
                    argv = entry["argv"]
                    self.assertEqual(argv[argv.index("--")+1:], plan["exact_arguments"](
                        {"id": "CG-13" if disaster else "CG-15"}, case))
            if suite == "managed-foca-disaster":
                self.assertEqual(record["managed_recovery_operator"]["sha256"],
                                 cell_groups.sha(output / "cellule-perf-cell-group"))
            if suite in ("cg13-recovery", "cg15-reclaim", "managed-foca-recovery", "managed-foca-disaster", "native-docker", "binding-capacity",
                         "foca-availability", "foca-fleet", "queue-primitives", cell_groups.KV_PAYLOAD_SUITE):
                expected = [f"{record['prefix']}/case-{number:02}"
                            for number in range(1, len(executed) + 1)]
                self.assertEqual(observed_prefixes, expected)
                self.assertEqual(len(set(observed_prefixes)), len(executed))
                self.assertEqual([entry["store_prefix"] for entry in record["commands"]],
                                 [record["prefix"], *expected])
            if suite == cell_groups.KV_PAYLOAD_SUITE:
                if fault == "profile":
                    self.assertEqual([entry["case"] for entry in record["evidence_failures"]], list(cases))
                elif not fault:
                    self.assertEqual([len(record["kv_payload_profiles"][case]) for case in cases], [2, 4])
            if fault:
                self.assertEqual(record["status"], "FAILED")
                self.assertEqual(len(executed), len(cases) if keep_going else 1)
                if keep_going:
                    expected_failures = ([cell_groups.named_service_evidence.RUSTFS_CASE]
                                         if fault == "windows" else list(cases))
                    self.assertEqual(record["failed_cases"], expected_failures)
            else:
                self.assertEqual(record["status"], "PASSED")
                self.assertEqual(executed, list(cases))
                summary = json.loads(report.getvalue().splitlines()[-1])
                self.assertEqual(summary["image_modes_per_case"],
                                 None if suite == "native-docker" else
                                 0 if suite in ("immutable-payloads", "foca-fleet", "foca-availability") else
                                 1 if suite in (
                                     "binding-capacity", "binding-settlement-diagnostic",
                                     "managed-shutdown-retirement", "python-dependent-typed-rpc",
                                     "javascript-dependent-typed-rpc", "javascript-dependent-typed-rpc-s3",
                                     "python-named-service-cancellation",
                                     "javascript-named-service-cancellation",
                                     "python-cron-leader", "python-alarm-leader",
                                     "javascript-queue-s3", "python-queue-s3",
                                     "python-axum-websockets",
                                     "javascript-axum-websockets",
                                     "python-filesystem-leader",
                                     "javascript-filesystem-leader",
                                     "python-guest-deadline",
                                     "javascript-guest-deadline",
                                 ) else 2)
                if suite == "native-docker":
                    self.assertEqual(summary["rustfs_cases"], 7)
                    self.assertEqual(record["planned_configurations"], {
                        "docker_backend_joins_processes_and_retains_original_receipts": 1,
                        "docker_backend_reopens_exact_receipt_after_owner_kill": 1,
                        "docker_backend_shutdown_fences_processes_when_journal_fails": 1,
                        "docker_backend_seals_expired_unsubmitted_deletes_without_replay": 1,
                        "rustfs_native_docker_executes_and_recovers_shared_quorum": 4,
                        "rustfs_native_docker_refuses_execution_without_source_proof": 4,
                        "rustfs_native_sandboxes_execute_and_cleanup_through_shared_quorum": 4,
                        "rustfs_native_sandboxes_refuse_unproved_parent_dispatch": 4,
                        "rustfs_native_sandbox_retirement_preserves_requested_s3_minimum": 2,
                        "rustfs_native_sandbox_deletion_preserves_input_proof": 2,
                        "rustfs_native_sandbox_start_shares_parent_output_proof": 2,
                    })
                if suite in ("managed-foca-recovery", "ordinary-sql-bindings", "ordinary-kv-bindings", "queue-primitives"):
                    self.assertEqual(record["operator_cli"]["sha256"], cell_groups.sha(output / "cellule"))
                else:
                    self.assertNotIn("operator_cli", record)
                    if suite == "immutable-payloads":
                        self.assertNotIn("three-voter", record["limitations"])
                        self.assertIn("no Raft voters", record["limitations"])
                    elif suite == "ordinary-alarms":
                        self.assertIn("Quorum/S3 namespace minima", record["limitations"])
                        self.assertIn("No operator CLI", record["limitations"])

    def test_formal_recovery_suites_match_plan_and_refuse_empty_selection(self):
        for suite in ("cg13-recovery", "cg15-reclaim"):
            self.campaign(suite=suite)
            self.campaign("zero", suite=suite)

    def test_foca_disaster_pins_cold_operator_and_isolates_prefixes(self):
        self.campaign(suite="managed-foca-disaster")
        self.campaign("zero", suite="managed-foca-disaster")

    def test_sql_uses_the_frozen_cli_for_every_case(self):
        self.campaign()

    def test_stock_cargo_target_directory_supplies_the_cli(self):
        self.campaign(stock_target=True)

    def test_sql_refuses_a_changed_frozen_cli(self):
        self.campaign("tamper")

    def test_sql_refuses_success_with_no_selected_test(self):
        self.campaign("zero")

    def test_payload_campaign_does_not_claim_voter_or_cli_qualification(self):
        self.campaign(suite="immutable-payloads")


class AlarmCampaignTests(unittest.TestCase):
    campaign = SqlCampaignTests.campaign

    def test_alarms_capture_exact_cases_without_claiming_cli_qualification(self):
        self.campaign(suite="ordinary-alarms")

    def test_alarms_refuse_success_with_no_selected_test(self):
        self.campaign("zero", "ordinary-alarms")

    def test_alarms_collect_independent_cases_without_waiving_failures(self):
        self.campaign("zero", "ordinary-alarms", keep_going=True)


class LiveBindingRecoveryCampaignTests(unittest.TestCase):
    campaign = SqlCampaignTests.campaign

    def test_recovery_captures_both_image_cases_without_claiming_cli(self):
        self.assertEqual(cell_groups.SUITES["live-binding-recovery"][1], (
            "rustfs_live_materialized_binding_recovery_and_unused_sequence",
            "rustfs_live_extent_binding_recovery_and_unused_sequence",
        ))
        self.campaign(suite="live-binding-recovery")

    def test_recovery_refuses_success_with_no_selected_test(self):
        self.campaign("zero", "live-binding-recovery")

    def test_recovery_preserves_each_failed_case(self):
        self.campaign("zero", "live-binding-recovery", keep_going=True)


class EventStreamCampaignTests(unittest.TestCase):
    campaign = SqlCampaignTests.campaign

    def test_events_capture_native_axum_and_retention_cases(self):
        self.campaign(suite="ordinary-event-stream")

    def test_events_refuse_success_with_no_selected_test(self):
        self.campaign("zero", "ordinary-event-stream")

    def test_events_collect_independent_cases_without_waiving_failures(self):
        self.campaign("zero", "ordinary-event-stream", keep_going=True)


class QueueCampaignTests(unittest.TestCase):
    campaign = SqlCampaignTests.campaign

    def test_queue_uses_the_frozen_cli_for_every_case(self):
        self.campaign(suite="queue-primitives")

    def test_queue_refuses_a_changed_frozen_cli(self):
        self.campaign("tamper", "queue-primitives")

    def test_queue_refuses_success_with_no_selected_test(self):
        self.campaign("zero", "queue-primitives")

    def test_queue_collects_independent_cases_without_waiving_failures(self):
        self.campaign("zero", "queue-primitives", keep_going=True)

    def test_queue_load_proof_validates_interleaved_observations(self):
        case = "rustfs_queue_load_preserves_acknowledged_messages"
        observations = queue_observations()
        def output(values, summary="ok. 1 passed; 0 failed; 0 ignored;"):
            return (f"test {case} ... "
                    + "".join("QUEUE_LOAD " + json.dumps(value) + "\n" for value in values)
                    + "ok\ntest result: " + summary + "\n")
        self.assertTrue(cell_groups.exact_case_passed(output(observations), case))
        with self.assertRaises(ValueError):
            cell_groups.exact_case_passed(output([]), case)
        self.assertFalse(cell_groups.exact_case_passed(output(observations, "FAILED. 0 passed; 1 failed;"), case))
        with self.assertRaises(ValueError):
            cell_groups.exact_case_passed(output(observations[:1]), case)
        observations[1]["uniqueMessageIds"] = 527
        with self.assertRaises(ValueError):
            cell_groups.exact_case_passed(output(observations), case)

    def test_four_in_flight_control_requires_observed_concurrency_and_original_limits(self):
        case = "rustfs_queue_four_in_flight_preserves_acknowledged_messages"

        def output(values):
            return (f"test {case} ... "
                    + "".join("QUEUE_LOAD " + json.dumps(value) + "\n" for value in values)
                    + "ok\ntest result: ok. 1 passed; 0 failed; 0 ignored;\n")

        self.assertTrue(cell_groups.exact_case_passed(output(queue_observations(2)), case))
        for key, value in (("peakInFlightRequests", 3), ("inFlightRequests", 2),
                           ("perQueueInFlight", 1), ("ordinarySlots", 9),
                           ("ordinaryBytes", 262144), ("callbackSlots", 4),
                           ("producers", 2), ("queues", 1), ("batchMessages", 4),
                           ("uniqueMessageIds", 527)):
            with self.subTest(key=key):
                observations = queue_observations(2)
                observations[1][key] = value
                with self.assertRaises(ValueError):
                    cell_groups.exact_case_passed(output(observations), case)
        with self.assertRaises(ValueError):
            cell_groups.exact_case_passed(output(queue_observations()), case)
        with self.assertRaises(ValueError):
            cell_groups.exact_case_passed(output(queue_observations(2)[:1]), case)


class KvCampaignTests(unittest.TestCase):
    campaign = SqlCampaignTests.campaign

    def test_kv_capture_preserves_diagnostics_and_strict_success(self):
        case = "rustfs_ordinary_kv_bindings_use_managed_shared_groups"
        diagnostics = "public KV Contract node=0: status=200\n"
        summary = "test result: ok. 1 passed; 0 failed; 0 ignored;\n"
        captured = (f"test {case} ... ok\n\nsuccesses:\n\n"
                    f"---- {case} stdout ----\n" + diagnostics + summary)
        self.assertTrue(cell_groups.exact_case_passed(captured, case))
        interleaved = f"test {case} ... " + diagnostics + "ok\n" + summary
        self.assertFalse(cell_groups.exact_case_passed(interleaved, case))
        self.assertFalse(cell_groups.exact_case_passed(
            captured.replace("1 passed;", "0 passed;"), case))

    def test_kv_uses_the_frozen_cli_for_every_case(self):
        self.campaign(suite="ordinary-kv-bindings")

    def test_kv_refuses_a_changed_frozen_cli(self):
        self.campaign("tamper", "ordinary-kv-bindings")

    def test_kv_refuses_success_with_no_selected_test(self):
        self.campaign("zero", "ordinary-kv-bindings")




class DiscoveryCampaignTests(unittest.TestCase):
    campaign = SqlCampaignTests.campaign

    def test_fleet_discovery_uses_versioned_isolated_leases(self):
        self.campaign(suite="foca-fleet")
        self.campaign("zero", "foca-fleet", keep_going=True)

    def test_availability_uses_independent_store_prefixes_and_exact_selectors(self):
        self.campaign(suite="foca-availability")
        self.campaign("zero", "foca-availability", keep_going=True)
        self.campaign("windows", "foca-availability", keep_going=True)

    def test_rotation_and_recovery_use_isolated_prefixes_and_frozen_operator(self):
        self.assertIn("bootstrap::lifecycle::recovery::rustfs_foca_interrupted_repair_preserves_writes_through_voter_replacement",
                      cell_groups.SUITES["managed-foca-recovery"][1])
        self.campaign(suite="managed-foca-recovery")
        self.campaign("tamper", "managed-foca-recovery")
        self.campaign("zero", "managed-foca-recovery", keep_going=True)


class RetirementCampaignTests(unittest.TestCase):
    campaign = SqlCampaignTests.campaign

    def test_retirement_counts_one_image_per_explicit_case(self):
        self.campaign(suite="managed-shutdown-retirement")

    def test_retirement_refuses_zero_selection(self):
        self.campaign("zero", "managed-shutdown-retirement")


class WorkflowCampaignTests(unittest.TestCase):
    campaign = SqlCampaignTests.campaign

    def test_workflows_capture_exact_native_and_axum_cases(self):
        self.campaign(suite="ordinary-workflows")

    def test_workflows_refuse_success_with_no_selected_test(self):
        self.campaign("zero", "ordinary-workflows")

    def test_workflows_preserve_each_failed_case(self):
        self.campaign("zero", "ordinary-workflows", keep_going=True)


class WorkflowLifecycleCampaignTests(unittest.TestCase):
    campaign = SqlCampaignTests.campaign

    def test_binding_capacity_selects_receipt_client_and_image_cases_at_both_minima(self):
        self.assertEqual(cell_groups.SUITES["binding-capacity"][1], (
            "rustfs_quorum_settles_binding_at_receipt_and_client_capacity",
            "rustfs_s3_settles_binding_at_receipt_and_client_capacity",
            "rustfs_quorum_settles_binding_at_full_image",
            "rustfs_s3_settles_binding_at_full_image",
            "rustfs_quorum_settles_full_image_binding_after_leader_stop",
            "rustfs_s3_settles_full_image_binding_after_leader_stop",
            "rustfs_s3_target_settles_full_image_binding_after_leader_stop",
            "rustfs_extent_s3_target_settles_full_image_binding_after_leader_stop",
        ))

    def test_lifecycle_captures_native_and_axum_cases(self):
        for suite in ("workflow-lifecycle", "workflow-deletion", "queue-transfer-identity", "binding-settlement", "binding-settlement-diagnostic", "binding-settlement-output-loss", "binding-ack-recovery", "binding-capacity"):
            with self.subTest(suite=suite):
                self.campaign(suite=suite)

    def test_lifecycle_refuses_zero_selection(self):
        for suite in ("workflow-lifecycle", "workflow-deletion", "queue-transfer-identity", "binding-settlement", "binding-settlement-diagnostic", "binding-settlement-output-loss", "binding-ack-recovery", "binding-capacity"):
            with self.subTest(suite=suite):
                self.campaign("zero", suite)

    def test_lifecycle_preserves_each_failed_case(self):
        for suite in ("workflow-lifecycle", "workflow-deletion", "queue-transfer-identity", "binding-settlement", "binding-settlement-diagnostic", "binding-settlement-output-loss", "binding-ack-recovery", "binding-capacity"):
            with self.subTest(suite=suite):
                self.campaign("zero", suite, keep_going=True)


class ProviderJournalCampaignTests(unittest.TestCase):
    campaign = SqlCampaignTests.campaign

    def test_provider_suite_selects_the_fixed_public_entrypoints(self):
        self.assertEqual(cell_groups.SUITES["provider-journals"][1], (
            "rustfs_provider_binding_journals_use_shared_quorum",
            "rustfs_provider_effects_reuse_only_unchanged_invocation_checkpoints",
            "rustfs_provider_supervision_recovers_without_application_requests",
        ))
        self.campaign(suite="provider-journals")

    def test_provider_suite_refuses_zero_selection(self):
        self.campaign("zero", "provider-journals")

    def test_provider_suite_preserves_every_failure(self):
        self.campaign("zero", "provider-journals", keep_going=True)

    def test_native_docker_selects_fixed_physical_and_public_cases(self):
        target, cases, _, _ = cell_groups.SUITES["native-docker"]
        self.assertEqual(target, "native_cell_groups_docker")
        self.assertEqual(cases, (
            "docker_backend_joins_processes_and_retains_original_receipts",
            "docker_backend_reopens_exact_receipt_after_owner_kill",
            "docker_backend_shutdown_fences_processes_when_journal_fails",
            "docker_backend_seals_expired_unsubmitted_deletes_without_replay",
            "rustfs_native_docker_executes_and_recovers_shared_quorum",
            "rustfs_native_docker_refuses_execution_without_source_proof",
            "rustfs_native_sandboxes_execute_and_cleanup_through_shared_quorum",
            "rustfs_native_sandboxes_refuse_unproved_parent_dispatch",
            "rustfs_native_sandbox_retirement_preserves_requested_s3_minimum",
            "rustfs_native_sandbox_deletion_preserves_input_proof",
            "rustfs_native_sandbox_start_shares_parent_output_proof",
        ))
        self.campaign(suite="native-docker")

    def test_native_docker_refuses_zero_selection(self):
        self.campaign("zero", suite="native-docker")

    def test_native_docker_preserves_all_failures(self):
        self.campaign("zero", suite="native-docker", keep_going=True)

    def test_controller_provider_selects_the_fixed_public_entrypoints(self):
        self.assertEqual(cell_groups.SUITES["controller-provider"][1], (
            "rustfs_controller_provider_sessions_preserve_shared_group_durability",
            "rustfs_controller_provider_recovers_without_replaying_compute",
            "rustfs_controller_provider_expiry_seals_unsubmitted_creates",
            "rustfs_controller_provider_recovers_live_write_without_replay",
            "rustfs_controller_provider_reconciles_live_exec_before_destroy",
            "rustfs_controller_retirement_confirmation_survives_lost_s3_proof",
            "rustfs_controller_retirement_confirmation_waits_for_independent_fence",
            "rustfs_controller_routine_inspection_yields_after_fencing_to_foreground",
            "rustfs_controller_routine_inspection_yields_after_overlapping_s3_checkpoint",
        ))
        self.campaign(suite="controller-provider")

    def test_controller_provider_refuses_zero_selection(self):
        self.campaign("zero", "controller-provider")

    def test_controller_provider_preserves_every_failure(self):
        self.campaign("zero", "controller-provider", keep_going=True)


class PayloadLifecycleCampaignTests(unittest.TestCase):
    campaign = SqlCampaignTests.campaign

    def test_public_kv_payload_cases_use_independent_prefixes(self):
        _, cases, _, _ = cell_groups.SUITES[cell_groups.KV_PAYLOAD_SUITE]
        self.assertEqual(cases, (
            "rustfs_kv_payload_reads_resume_after_outage_and_retained_restart",
            "rustfs_kv_payload_survives_collection_and_replay_from_an_older_cut",
        ))
        self.campaign(suite=cell_groups.KV_PAYLOAD_SUITE)

    def test_public_kv_payload_requires_all_profiles_even_after_exact_case_success(self):
        self.campaign("profile", suite=cell_groups.KV_PAYLOAD_SUITE, keep_going=True)

    def test_payload_and_filesystem_campaigns_capture_exact_cases(self):
        for suite in ("ordinary-filesystem", "filesystem-conformance", "ordinary-blob", "ordinary-cache", "external-payload-recovery", "filesystem-disaster", "shared-websockets"):
            with self.subTest(suite=suite):
                self.campaign(suite=suite)

    def test_payload_and_filesystem_campaigns_refuse_empty_success(self):
        for suite in ("ordinary-filesystem", "filesystem-conformance", "ordinary-blob", "ordinary-cache", "external-payload-recovery", "filesystem-disaster", "shared-websockets"):
            with self.subTest(suite=suite):
                self.campaign("zero", suite=suite)


class AuxiliaryStreamsCampaignTests(unittest.TestCase):
    campaign = SqlCampaignTests.campaign

    def test_selects_the_fixed_auxiliary_and_regression_entrypoints(self):
        _, cases, _, _ = cell_groups.SUITES["auxiliary-streams"]
        self.assertEqual(cases, (
            "rustfs_shared_abort_timers_and_streams_stay_inside_their_invocation",
            "rustfs_shared_critical_sections_and_html_rewriting_hold_the_cell_writer",
            "rustfs_ordinary_cell_fetch_retains_http_response_and_child_identity",
            "rustfs_ordinary_named_cell_bindings_use_shared_group_quorum",
            "rustfs_ordinary_http_services_and_generated_rpc_use_shared_quorum",
            "rustfs_ordinary_cache_and_response_bodies_use_shared_quorum",
        ))
        self.campaign(suite="auxiliary-streams")

    def test_refuses_zero_selection(self):
        self.campaign("zero", "auxiliary-streams")

    def test_preserves_every_failure(self):
        self.campaign("zero", "auxiliary-streams", keep_going=True)


class SharedWorkerLoaderCampaignTests(unittest.TestCase):
    campaign = SqlCampaignTests.campaign

    def test_selects_the_loader_and_service_regression_entrypoints(self):
        _, cases, _, _ = cell_groups.SUITES["shared-worker-loader"]
        self.assertEqual(cases, (
            "rustfs_shared_worker_loads_and_calls_are_owned_io_of_the_activation",
            "rustfs_ordinary_http_services_and_generated_rpc_use_shared_quorum",
        ))
        self.campaign(suite="shared-worker-loader")

    def test_refuses_zero_selection(self):
        self.campaign("zero", "shared-worker-loader")

    def test_preserves_every_failure(self):
        self.campaign("zero", "shared-worker-loader", keep_going=True)


class JavaScriptWebSocketCampaignTests(unittest.TestCase):
    campaign = SqlCampaignTests.campaign

    def test_runs_both_engines_from_the_adapter_crate(self):
        target, cases, _, _ = cell_groups.SUITES["javascript-websockets"]
        self.assertEqual(target, "shared_websockets")
        self.assertEqual(cases, (
            "rustfs_javascript_websocket_sessions_survive_leader_moves",
            "rustfs_node_websocket_sessions_survive_leader_moves",
        ))
        self.campaign(suite="javascript-websockets")

    def test_runs_both_engines_through_axum_at_materialized_quorum(self):
        suite = "javascript-axum-websockets"
        target, cases, _, _ = cell_groups.SUITES[suite]
        self.assertEqual(target, "shared_websockets")
        self.assertEqual(cases, (
            "rustfs_javascript_axum_websocket_sessions_survive_leader_moves",
            "rustfs_node_axum_websocket_sessions_survive_leader_moves",
        ))
        self.assertEqual(cell_groups.ADAPTER_PACKAGES[suite], ("cellule-javascript", "embed,node"))
        self.campaign(suite=suite)

    def test_refuses_zero_selection(self):
        self.campaign("zero", "javascript-websockets")

    def test_preserves_every_failure(self):
        self.campaign("zero", "javascript-websockets", keep_going=True)


class PythonWebSocketCampaignTests(unittest.TestCase):
    campaign = SqlCampaignTests.campaign

    def test_runs_the_python_room_from_the_adapter_crate(self):
        target, cases, _, _ = cell_groups.SUITES["python-websockets"]
        self.assertEqual(target, "shared_websockets")
        self.assertEqual(cases, ("rustfs_python_websocket_sessions_survive_leader_moves",))
        self.assertEqual(cell_groups.ADAPTER_PACKAGES["python-websockets"], ("cellule-python", "embed"))
        self.campaign(suite="python-websockets")

    def test_refuses_zero_selection(self):
        self.campaign("zero", "python-websockets")

    def test_selects_only_the_axum_materialized_quorum_case(self):
        suite = "python-axum-websockets"
        target, cases, _, _ = cell_groups.SUITES[suite]
        self.assertEqual(target, "shared_websockets")
        self.assertEqual(cases, ("rustfs_python_axum_websocket_sessions_survive_leader_moves",))
        self.assertEqual(cell_groups.ADAPTER_PACKAGES[suite], ("cellule-python", "embed"))
        self.campaign(suite=suite)


class LanguageBindingCampaignTests(unittest.TestCase):
    campaign = SqlCampaignTests.campaign

    def test_binding_suites_select_their_adapter_and_exact_case(self):
        for language in ("javascript", "python"):
            with self.subTest(language=language):
                suite = f"{language}-bindings"
                target, cases, _, _ = cell_groups.SUITES[suite]
                self.assertEqual(target, "shared_bindings")
                engines = ("javascript", "node") if language == "javascript" else ("python",)
                self.assertEqual(cases, tuple(
                    f"rustfs_{engine}_shared_service_bindings_survive_leader_transfer" for engine in engines))
                features = "embed,node" if language == "javascript" else "embed"
                self.assertEqual(cell_groups.ADAPTER_PACKAGES[suite], (f"cellule-{language}", features))
                self.campaign(suite=suite)

    def test_dependent_rpc_profile_selects_the_hosted_cpython_adapter(self):
        suite = "python-dependent-typed-rpc"
        target, cases, _, _ = cell_groups.SUITES[suite]
        self.assertEqual(target, "shared_typed_rpc")
        self.assertEqual(cases, ("rustfs_python_shared_dependent_typed_rpc_preserves_target_receipt",))
        self.assertEqual(cell_groups.ADAPTER_PACKAGES[suite], ("cellule-python", "embed"))
        self.campaign(suite=suite)

    def test_queue_s3_suites_select_the_exact_hosted_cases(self):
        for language, engines, features in (
            ("javascript", ("javascript", "node"), "embed,node"),
            ("python", ("python",), "embed"),
        ):
            with self.subTest(language=language):
                suite = f"{language}-queue-s3"
                target, cases, _, _ = cell_groups.SUITES[suite]
                self.assertEqual(target, "shared_bindings")
                self.assertEqual(cases, tuple(
                    f"rustfs_{engine}_shared_queue_isolated_extents_s3" for engine in engines))
                self.assertEqual(cell_groups.ADAPTER_PACKAGES[suite], (f"cellule-{language}", features))
                self.campaign(suite=suite)

    def test_alarm_leader_selects_the_hosted_cpython_adapter(self):
        suite = "python-alarm-leader"
        target, cases, _, _ = cell_groups.SUITES[suite]
        self.assertEqual(target, "shared_alarm")
        self.assertEqual(cases, ("rustfs_python_shared_alarm_fires_after_its_leader_stops",))
        self.assertEqual(cell_groups.ADAPTER_PACKAGES[suite], ("cellule-python", "embed"))
        self.campaign(suite=suite)

    def test_cron_leader_selects_the_hosted_cpython_adapter(self):
        suite = "python-cron-leader"
        target, cases, _, _ = cell_groups.SUITES[suite]
        self.assertEqual(target, "shared_cron")
        self.assertEqual(cases, ("rustfs_python_shared_cron_declines_retry_after_leader_stop",))
        self.assertEqual(cell_groups.ADAPTER_PACKAGES[suite], ("cellule-python", "embed"))
        self.campaign(suite=suite)

    def test_named_service_cancellation_selects_the_hosted_cpython_adapter(self):
        suite = "python-named-service-cancellation"
        target, cases, _, _ = cell_groups.SUITES[suite]
        self.assertEqual(target, "shared_named_service")
        self.assertEqual(cases, ("rustfs_python_shared_named_service_cancels_after_checkpoint",))
        self.assertEqual(cell_groups.ADAPTER_PACKAGES[suite], ("cellule-python", "embed"))
        self.campaign(suite=suite)

    def test_filesystem_leader_selects_the_hosted_cpython_adapter(self):
        suite = "python-filesystem-leader"
        target, cases, _, _ = cell_groups.SUITES[suite]
        self.assertEqual(target, "shared_filesystem")
        self.assertEqual(cases, ("rustfs_python_shared_filesystem_recovers_after_leader_stop",))
        self.assertEqual(cell_groups.ADAPTER_PACKAGES[suite], ("cellule-python", "embed"))
        self.campaign(suite=suite)

    def test_filesystem_leader_selects_axum_v8_and_node(self):
        suite = "javascript-filesystem-leader"
        target, cases, _, _ = cell_groups.SUITES[suite]
        self.assertEqual(target, "shared_filesystem")
        self.assertEqual(cases, (
            "rustfs_javascript_axum_shared_filesystem_recovers_after_leader_stop",
            "rustfs_node_axum_shared_filesystem_recovers_after_leader_stop",
        ))
        self.assertEqual(cell_groups.ADAPTER_PACKAGES[suite], ("cellule-javascript", "embed,node"))
        self.campaign(suite=suite)

    def test_guest_deadline_selects_the_packaged_cpython_adapter(self):
        suite = "python-guest-deadline"
        target, cases, _, _ = cell_groups.SUITES[suite]
        self.assertEqual(target, "primitive_guest_storage")
        self.assertEqual(cases, ("rustfs_python_packaged_storage_retires_expired_context",))
        self.assertEqual(cell_groups.ADAPTER_PACKAGES[suite], ("cellule-python", "embed"))
        self.campaign(suite=suite)

    def test_guest_deadline_selects_packaged_v8_and_node(self):
        suite = "javascript-guest-deadline"
        target, cases, _, _ = cell_groups.SUITES[suite]
        self.assertEqual(target, "primitive_guest_storage")
        self.assertEqual(cases, (
            "rustfs_v8_bundled_storage_retires_expired_context",
            "rustfs_node_packaged_storage_retires_expired_context",
        ))
        self.assertEqual(cell_groups.ADAPTER_PACKAGES[suite], ("cellule-javascript", "embed,node"))
        self.campaign(suite=suite)

    def test_named_service_cancellation_selects_native_v8_and_axum_node(self):
        suite = "javascript-named-service-cancellation"
        target, cases, _, _ = cell_groups.SUITES[suite]
        self.assertEqual(target, "shared_named_service")
        self.assertEqual(cases, (
            "rustfs_javascript_shared_named_service_cancels_after_checkpoint",
            "rustfs_node_axum_shared_named_service_cancels_after_checkpoint",
        ))
        self.assertEqual(cell_groups.ADAPTER_PACKAGES[suite], ("cellule-javascript", "embed,node"))
        self.campaign(suite=suite)

    def test_dependent_rpc_profiles_select_native_v8_and_axum_node(self):
        suite = "javascript-dependent-typed-rpc"
        target, cases, _, _ = cell_groups.SUITES[suite]
        self.assertEqual(target, "shared_typed_rpc")
        self.assertEqual(cases, (
            "rustfs_javascript_shared_dependent_typed_rpc_preserves_target_receipt",
            "rustfs_node_axum_shared_dependent_typed_rpc_preserves_target_receipt",
        ))
        self.assertEqual(cell_groups.ADAPTER_PACKAGES[suite], ("cellule-javascript", "embed,node"))
        self.campaign(suite=suite)

    def test_dependent_rpc_s3_profile_selects_axum_node_only(self):
        suite = "javascript-dependent-typed-rpc-s3"
        target, cases, _, _ = cell_groups.SUITES[suite]
        self.assertEqual(target, "shared_typed_rpc")
        self.assertEqual(cases, (
            "rustfs_node_axum_shared_dependent_typed_rpc_preserves_target_receipt_extents_s3",
        ))
        self.assertEqual(cell_groups.ADAPTER_PACKAGES[suite], ("cellule-javascript", "node"))
        self.campaign(suite=suite)


class SharedTcpSocketsCampaignTests(unittest.TestCase):
    campaign = SqlCampaignTests.campaign

    def test_selects_the_socket_entrypoint(self):
        _, cases, _, _ = cell_groups.SUITES["shared-tcp-sockets"]
        self.assertEqual(cases, (
            "rustfs_shared_tcp_sockets_belong_to_their_invocation_and_send_after_proof",
        ))
        self.campaign(suite="shared-tcp-sockets")

    def test_refuses_zero_selection(self):
        self.campaign("zero", "shared-tcp-sockets")

    def test_preserves_every_failure(self):
        self.campaign("zero", "shared-tcp-sockets", keep_going=True)


class CacheEvidenceTests(unittest.TestCase):
    def test_requires_all_actual_profiles(self):
        lines = [f"CG17_CACHE_PROFILE extents={mode} minimum={minimum} "
                 "real_rustfs=true callbacks=6 cells=2 PASSED"
                 for mode in ("false", "true") for minimum in ("Quorum", "S3")]
        self.assertEqual(len(cell_groups.cache_observations("\n".join(lines))), 4)
        for invalid in (lines[:-1], lines + lines[:1], list(reversed(lines)),
                        [line.replace("real_rustfs=true", "real_rustfs=false") for line in lines],
                        [line.replace("callbacks=6", "callbacks=5") for line in lines],
                        [line.replace("cells=2", "cells=1") for line in lines]):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                cell_groups.cache_observations("\n".join(invalid))


class NativeDockerConfigurationTests(unittest.TestCase):
    def configuration(self, *, mismatch=False, unpinned=False, changed_image=False):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            selected = root / "selected.sock"
            other = root / "other.sock"
            with socket.socket(socket.AF_UNIX) as first, socket.socket(socket.AF_UNIX) as second:
                first.bind(str(selected))
                second.bind(str(other))
                image = "sha256:" + "b" * 64
                environment = {"CELLULE_DOCKER_BACKEND_SOCKET": str(other if mismatch else selected),
                               "CELLULE_DOCKER_BACKEND_IMAGE": "busybox:latest" if unpinned else image}

                def command(argv):
                    if argv[1] == "context":
                        self.assertEqual(argv[-1], "colima-cellule-multi-raft-fixture")
                        return json.dumps([{"Endpoints": {"docker": {"Host": "unix://" + str(selected)}}}])
                    self.assertEqual(argv[1:3], ["--context", "colima-cellule-multi-raft-fixture"])
                    return "sha256:" + "c" * 64 if changed_image else image

                with patch.object(cell_groups, "command", side_effect=command):
                    return cell_groups.docker_configuration("cellule-multi-raft-fixture", environment)

    def test_accepts_the_selected_owned_socket_and_preinstalled_digest(self):
        selected = self.configuration()
        self.assertEqual(selected["image"], "sha256:" + "b" * 64)

    def test_refuses_another_engine_before_physical_entry(self):
        with self.assertRaisesRegex(RuntimeError, "differs from the owned"):
            self.configuration(mismatch=True)

    def test_refuses_mutable_image_tags(self):
        with self.assertRaisesRegex(RuntimeError, "immutable"):
            self.configuration(unpinned=True)

    def test_refuses_a_different_preinstalled_image(self):
        with self.assertRaisesRegex(RuntimeError, "pinned"):
            self.configuration(changed_image=True)

    def test_refuses_missing_explicit_configuration(self):
        with self.assertRaisesRegex(RuntimeError, "explicit"):
            cell_groups.docker_configuration("cellule-multi-raft-fixture", {})


if __name__ == "__main__":
    unittest.main()
