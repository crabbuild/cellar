# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import contextlib
import io
import subprocess
import unittest
from unittest.mock import patch

import discovery_scale as scale


def results(names):
    return ("".join(f"test {name} ... ok\n" for name in names)
            + f"test result: ok. {len(names)} passed; 0 failed; 0 ignored; 1 filtered out\n")


class DiscoveryScaleTests(unittest.TestCase):
    def test_hybrid_requires_both_profiles_and_normalizes_by_duration(self):
        sample = "verified heartbeat sample owners=996 batch={} elapsed_ms={} puts={} gets=3000 historical_gets=0"
        direct = sample.format("false", 10_000, 2000)
        batch = sample.format("true", 12_000, 240)
        output = direct + "\n" + batch
        self.assertEqual(scale.verify_heartbeat_rates(output), {"false": 200, "true": 20})
        for invalid in ("", direct, batch, direct + "\n" + direct, output.replace("240", "241"),
                        output.replace("12000", "9000"), output.replace("puts=2000 ", "puts=0 ")):
            with self.assertRaises(ValueError):
                scale.verify_heartbeat_rates(invalid)

    def test_exact_case_inventory(self):
        cases = ("first", "second")
        scale.verify(results(cases[::-1]), cases)
        for output in (results(()), results(cases[:1]), results(("first", "first")),
                       results(("first", "other")), results(cases) + results(cases),
                       results(cases).replace("0 ignored", "1 ignored")):
            with self.subTest(output=output), self.assertRaises(ValueError):
                scale.verify(output, cases)

    def test_ignored_suites_and_live_listeners_are_separate(self):
        self.assertEqual({case for case in scale.PARTITION_POLICY if case.startswith("service_registration::")}, {
            "service_registration::lost_publication_and_withdrawal_replies_preserve_one_boot",
            "service_registration::shutdown_during_publication_reconciles_before_releasing",
            "service_registration::concurrent_replacement_survives_late_withdrawal",
            "service_registration::a_fresh_listener_cannot_take_over_a_journaled_boot",
            "service_registration::revocation_stops_the_owner_and_retires_its_binding",
            "service_registration::unavailable_catalog_reports_unconfirmed_withdrawal",
            "service_registration::reissue_requires_an_uncommitted_request_and_unchanged_reservation",
            "service_registration::invalid_startup_never_publishes_a_binding",
            "service_registration::journal_write_failure_prevents_publication",
            "service_registration::application::untrusted_heartbeat_timestamp_stops_listener_and_withdraws_boot",
            "service_registration::application::admission_checks_readiness_identity_and_drains_before_withdrawal",
            "service_registration::application::drain_timeout_cancels_work_and_retires_only_the_service",
            "service_registration::application::invalid_application_identity_is_refused_before_publication",
            "service_registration::application::slow_verification_spares_capacity_and_rechecks_readiness",
            "service_registration::application::replacement_during_final_read_fences_an_authenticated_dial",
            "service_registration::application::denial_and_dial_timeout_do_not_admit_work",
            "service_registration::application::lost_heartbeat_reply_recovers_without_a_catalog_revision",
            "service_registration::application::crashed_service_expires_and_a_late_commit_cannot_revive_it",
            "service_registration::application::replacement_rejects_the_interrupted_process_heartbeat",
            "service_registration::restart_retires_unconfirmed_boot_and_resumes_interrupted_cleanup",
            "service_registration::restart_fences_a_late_replacement_without_removing_the_predecessor",
            "service_registration::restart_rechecks_the_receipt_when_publication_beats_the_fence",
            "service_registration::restart_preserves_a_newer_boot_and_rejects_damaged_state",
        })
        for mode in ("targeted", "active"):
            self.assertIn(f"bootstrap::lifecycle::recovery::foca_{mode}_repair_preserves_writes_through_voter_replacement",
                          scale.MANAGED)
        self.assertIn("bootstrap::lifecycle::trust_rollout::foca_trust_rollout_preserves_quorum_across_sparse_partitions",
                      scale.MANAGED)
        self.assertIn("raft::catalog::range_directory::inventory::tests::inventory_rejects_unrooted_routes_and_missing_births",
                      scale.LIBRARY)
        self.assertIn("raft::discovery::listener::tests::renewal_backoff_polls_trust_and_rejects_revocation_before_the_next_write",
                      scale.LIBRARY)
        self.assertIn("raft::catalog::range_directory::inventory::tests::inventory_walks_8192_groups_on_1000_nodes",
                      scale.INVENTORY)
        self.assertIn("raft::discovery::quorum_tests::live_owners_rotate_repair_and_remove",
                      scale.SCALE)
        self.assertIn("raft::discovery::quorum_tests::thousand_live_owners_rotate_repair_and_remove",
                      scale.LOOPBACK)
        self.assertIn("raft::discovery::quorum_tests::targeted_fallback_rejoins_after_managed_voter_loss",
                      scale.SCALE)
        self.assertIn("raft::discovery::quorum_tests::thousand_targeted_fallback_rejoins_after_managed_voter_loss",
                      scale.FALLBACK_LOOPBACK)
        self.assertIn("raft::discovery::quorum_tests::partitioned_owners_repair_across_three_partitions",
                      scale.SCALE)
        self.assertIn("raft::discovery::quorum_tests::partitioned_owners_rejoin_after_managed_voter_loss",
                      scale.SCALE)
        self.assertEqual(scale.PARTITION_LOOPBACK, (
            "raft::discovery::quorum_tests::thousand_partitioned_owners_rotate_repair_and_remove",))
        self.assertEqual(scale.PARTITION_FALLBACK, (
            "raft::discovery::quorum_tests::thousand_partitioned_owners_rejoin_after_managed_voter_loss",))
        self.assertEqual(scale.REGISTERED_QUORUM, (
            "raft::discovery::quorum_tests::listener_registered_services_repair_across_seven_partitions",))

        self.assertEqual(scale.SERVICE_EXTENDED, (
            "raft::discovery::service_owner_tests::ten_thousand_service_owners_and_a_managed_boot",))

        def cargo(argv, **kwargs):
            names = [arg for arg in argv[argv.index("--") + 1:] if not arg.startswith("--")]
            return subprocess.CompletedProcess(argv, 0, results(names))

        for flags in ([], ["--reservations"], ["--quorum-loopback"], ["--quorum-loopback", "--reservations"],
                      ["--quorum-loopback", "--loopback"], ["--loopback"], ["--loopback", "--reservations"],
                      ["--extended-loopback"], ["--loopback", "--extended-loopback"]):
            args = ["discovery_scale.py", *flags]
            with patch("sys.argv", args), patch("subprocess.run", side_effect=cargo) as run, \
                    contextlib.redirect_stdout(io.StringIO()):
                scale.main()
            groups = [scale.PLACEMENT, scale.AVAILABILITY, scale.PARTITION_POLICY, scale.LIBRARY, scale.SCALE, scale.MANAGED,
                      scale.TRANSITIONS, scale.DISASTER]
            if set(flags) & {"--reservations", "--loopback", "--extended-loopback"}:
                groups.extend((scale.RESERVATIONS, scale.SERVICE_BINDINGS))
            if set(flags) & {"--quorum-loopback", "--loopback"}:
                groups.extend((scale.INVENTORY, scale.LOOPBACK, scale.MANAGED_LOOPBACK, scale.FALLBACK_LOOPBACK,
                               scale.PARTITION_LOOPBACK, scale.PARTITION_FALLBACK, scale.SERVICE_QUORUM,
                               scale.REGISTERED_QUORUM))
            if "--loopback" in flags:
                groups.append(scale.SERVICE_LOOPBACK)
            if "--extended-loopback" in flags:
                groups.append(scale.SERVICE_EXTENDED)
            self.assertEqual(len(run.call_args_list), len(groups))
            for call, group in zip(run.call_args_list, groups):
                argv = call.args[0]
                self.assertIn("--exact", argv)
                self.assertIn("--test-threads=1", argv)
                self.assertEqual(argv[-len(group):], list(group))
                stream = group in (scale.RESERVATIONS, scale.SERVICE_BINDINGS, scale.SERVICE_QUORUM, scale.SERVICE_LOOPBACK,
                                   scale.REGISTERED_QUORUM, scale.SERVICE_EXTENDED, scale.INVENTORY,
                                   scale.LOOPBACK, scale.MANAGED_LOOPBACK, scale.FALLBACK_LOOPBACK,
                                   scale.PARTITION_LOOPBACK, scale.PARTITION_FALLBACK)
                self.assertEqual("--ignored" in argv, group == scale.SCALE or stream)
                self.assertEqual("--nocapture" in argv, stream or group == scale.MANAGED)

    def test_second_managed_trial_must_pass_independently(self):
        def cargo(argv, **kwargs):
            names = [arg for arg in argv[argv.index("--") + 1:] if not arg.startswith("--")]
            return subprocess.CompletedProcess(argv, int(tuple(names) == scale.MANAGED_LOOPBACK),
                                               results(names))

        with patch("sys.argv", ["discovery_scale.py", "--quorum-loopback"]), \
                patch("subprocess.run", side_effect=cargo), contextlib.redirect_stdout(io.StringIO()), \
                self.assertRaises(subprocess.CalledProcessError):
            scale.main()

    def test_error_status_wins_over_output(self):
        failed = subprocess.CompletedProcess([], 1, results(scale.LIBRARY))
        with patch("subprocess.run", return_value=failed), contextlib.redirect_stdout(io.StringIO()), \
                self.assertRaises(subprocess.CalledProcessError):
            scale.run(("cellule", "--lib"), scale.LIBRARY)
