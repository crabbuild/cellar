# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Regression checks for the mixed facet supervisor's proof boundaries."""
import unittest
from unittest.mock import Mock, patch

import facet_containers
import facet_voters as drill
from primitive_lab import RunnerError


class FacetVoters(unittest.TestCase):
    def test_clean_run_requires_all_counters_and_the_latency_bound(self):
        snapshots = [dict(available=True, counts={}) for _ in drill.SLOTS]
        result = dict(over_5s=0, post_restart_refusals=snapshots)
        drill.require_clean(result)
        with self.assertRaisesRegex(RunnerError, "five seconds"):
            drill.require_clean(dict(result, over_5s=1))
        with self.assertRaisesRegex(RunnerError, "missing voter"):
            drill.require_clean(dict(result, post_restart_refusals=snapshots[:-1]))
        snapshots[2]["available"] = False
        with self.assertRaisesRegex(RunnerError, "voter 3 .*unavailable"):
            drill.require_clean(result)
        snapshots[2].update(available=True, counts={"cell_command_deadline_refusals": 1})
        with self.assertRaisesRegex(RunnerError, "voter 3 .*refusals"):
            drill.require_clean(result)

    @patch("facet_process.time.sleep")
    def test_end_of_load_waits_for_each_archive(self, sleep):
        leader, follower = Mock(), Mock()
        leader.status.return_value = dict(archive=dict(published=42, stopped=False))
        follower.status.side_effect = [
            dict(archive=dict(published=41, stopped=False)),
            dict(archive=dict(published=43, stopped=False)),
        ]
        drill.archive_drained([leader, follower], 42)
        sleep.assert_called_once()
        self.assertEqual(follower.status.call_count, 2)

    @patch("facet_containers.output")
    def test_oom_is_not_a_successful_leader_kill(self, output):
        voter = object.__new__(facet_containers.Container)
        voter.id, voter.process = "test-voter", Mock()
        output.side_effect = ["test-voter", '{"Running":false,"ExitCode":137,"OOMKilled":true}']
        with self.assertRaisesRegex(RunnerError, "SIGKILL"):
            voter.crash()
        voter.process.wait.assert_called_once_with(timeout=15)

    @patch("facet_voters.subprocess.run")
    @patch("facet_voters.subprocess.check_output", return_value="test-container\n")
    @patch("facet_voters.probe_bucket", side_effect=RunnerError("probe failed"))
    @patch("facet_voters.free_ports", return_value=[12345])
    def test_docker_store_released_after_failed_probe(self, ports, probe, start, stop):
        credentials = {"access": "test-access", "secret": "test-secret"}
        with self.assertRaisesRegex(RunnerError, "probe failed"):
            with drill.docker_rustfs(credentials):
                self.fail("voters cannot start before the storage probe")
        ports.assert_called_once_with(1)
        probe.assert_called_once_with("http://127.0.0.1:12345", credentials)
        args = start.call_args.args[0]
        self.assertIn("127.0.0.1:12345:9000", args)
        self.assertIn("--rm", args)
        self.assertIn("type=volume,destination=/data", args)
        self.assertNotIn(credentials["secret"], " ".join(args))
        self.assertEqual(stop.call_args.args[0], ["docker", "stop", "test-container"])

    @patch("facet_process.time.sleep")
    def test_follower_must_apply_committed_position(self, sleep):
        primary, other = Mock(), Mock()
        primary.status.return_value = {"committed": 4, "applied": 4}
        other.status.side_effect = [{"applied": 3}, {"applied": 4}]
        self.assertEqual(drill.caught_up([primary, other], primary), 4)
        self.assertEqual(other.status.call_count, 2)
        sleep.assert_called_once()

    @patch("facet_process.time.sleep")
    def test_leader_waits_for_current_term_and_archive(self, sleep):
        primary = Mock(member=1)
        status = dict(ready=True, leader=1, term=3, applied=8, applied_term=3,
                      committed=8, archive=dict(published=8))
        primary.status.side_effect = [
            status, dict(status, applied_term=2), dict(status, archive=dict(published=7)),
            status, status, status,
        ]
        self.assertIs(drill.leader([primary]), primary)
        self.assertEqual(sleep.call_count, 2)

    def test_failed_mutation_stops_future_batches(self):
        voter = Mock()
        voter.call.side_effect = RunnerError("unknown outcome")
        with self.assertRaisesRegex(RunnerError, "unknown outcome"):
            drill.load(voter, ("python", "javascript"), 4, 1)
        voter.call.assert_called_once_with("load-0-0", "POST")

    def test_disappearing_alarm_is_not_a_pending_callback(self):
        voter = Mock()
        voter.call.return_value = ["rust", 41, None, False]
        with self.assertRaisesRegex(RunnerError, "unexpected alarm state"):
            drill.delivered(voter, "crash", ("javascript", "rust"), 0)
        voter.call.assert_called_once_with("crash", "GET")

    def test_reverse_upgrade_must_retain_alarm_write(self):
        voter = Mock()
        voter.call.return_value = ["rust", 41, None, False]
        with self.assertRaisesRegex(RunnerError, "reverse upgrade"):
            drill.reverse(voter, "crash", ("rust", "python"))
        voter.call.assert_called_once_with("crash", "PUT")


if __name__ == "__main__":
    unittest.main()
