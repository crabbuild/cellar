# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Daemon commands must use the backend's exact Engine and Colima home."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from daemon import Lab, verify_observer


def observer_journal():
    def lease(stage, observed, expires):
        return dict(phase="repair_observer_lease", stage=stage, observed_ms=observed,
                    expires_ms=expires, read_ms=4, identity_sha256="a" * 64)

    receipt = dict(member=1, revision=63, isolation_digest="b" * 64)
    return [dict(phase="repair_worker_ready"), lease("before_loss", 100, 980),
            dict(phase="repair_failure_joined", member=1), dict(phase="repair_removal_receipt", **receipt),
            lease("before_inspection", 10500, 11430), lease("after_inspection", 10570, 11430),
            dict(phase="repair_removed", **receipt)]


class ObserverProofTests(unittest.TestCase):
    def test_same_live_process_renews_across_loss(self):
        verify_observer(observer_journal())

    def test_requires_independent_inspection_after_receipt(self):
        for i, event in enumerate(observer_journal()):
            with self.subTest(index=i, phase=event["phase"]), self.assertRaises(ValueError):
                events = observer_journal()
                events.pop(i)
                verify_observer(events)
        events = observer_journal()
        events[4], events[5] = events[5], events[4]
        with self.assertRaises(ValueError):
            verify_observer(events)

    def test_refuses_changed_expired_or_unrenewed_authority(self):
        for index, change in [
            (1, dict(expires_ms=100)), (1, dict(expires_ms=1101)),
            (3, dict(member=2)), (3, dict(revision=64)), (3, dict(isolation_digest="c" * 64)),
            (4, dict(identity_sha256="c" * 64)), (4, dict(observed_ms=900, expires_ms=980)),
            (5, dict(identity_sha256="d" * 64)), (5, dict(expires_ms=10570)),
            (5, dict(expires_ms=11300)), (5, dict(observed_ms=10499)),
        ]:
            with self.subTest(index=index, change=change), self.assertRaises(ValueError):
                events = observer_journal()
                events[index].update(change)
                verify_observer(events)


class DaemonLabTests(unittest.TestCase):
    def test_refuses_unrelated_or_mismatched_profiles_before_any_command(self):
        with tempfile.TemporaryDirectory() as directory:
            for profile, context in [
                ('default', 'colima-default'),
                ('cellule-multi-raft-owned', 'colima-cellule-multi-raft-other'),
                ('cellule-multi-raft-owned', 'default'),
            ]:
                with patch('daemon.subprocess.check_output') as docker, patch('daemon.subprocess.run') as guest:
                    with self.assertRaises(ValueError):
                        Lab(profile, context, Path(directory).resolve())
                    docker.assert_not_called()
                    guest.assert_not_called()

    def test_requires_an_existing_explicit_colima_home(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            file = root / 'file'
            file.write_text('not a directory')
            for home in [Path('relative'), root / 'missing', file]:
                with self.assertRaises(ValueError):
                    Lab('cellule-multi-raft-owned', 'colima-cellule-multi-raft-owned', home)

    def test_docker_ignores_the_active_context_and_guest_binds_the_same_profile(self):
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory).resolve()
            lab = Lab('cellule-multi-raft-owned', 'colima-cellule-multi-raft-owned', home)
            with patch.dict(os.environ, {'DOCKER_CONTEXT': 'foreign', 'COLIMA_HOME': '/foreign', 'LIMA_HOME': '/foreign/lima'}):
                with patch('daemon.subprocess.check_output', return_value='own-engine\n') as docker:
                    self.assertEqual(lab.docker('info', '--format', '{{.ID}}'), 'own-engine')
                    self.assertEqual(docker.call_args.args[0], [
                        'docker', '--context', lab.context, 'info', '--format', '{{.ID}}'])
                with patch('daemon.subprocess.run', return_value=subprocess.CompletedProcess([], 0)) as guest:
                    lab.guest('printf own-engine\n')
                    self.assertEqual(guest.call_args.args[0], [
                        'colima', 'ssh', '--profile', lab.profile, '--', 'sh', '-s'])
                    self.assertEqual(guest.call_args.kwargs['env']['COLIMA_HOME'], str(home))
                    self.assertEqual(guest.call_args.kwargs['env']['LIMA_HOME'], str(home / '_lima'))
                    self.assertEqual(guest.call_args.kwargs['input'], 'printf own-engine\n')
            self.assertNotEqual(os.environ.get('COLIMA_HOME'), str(home))


if __name__ == '__main__':
    unittest.main()
