# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Seed recovery never changes identity, retries a rejection or scores load."""

import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from raft_groups import profile_layout
from raft_seed import audit_seeds, recover_seed, wait_for_seed_leader
from raft_workload import input_digest, model


class SeedRecovery(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        profile = dict(cells=dict(total=20, per_group=20), topology=dict(nodes=3),
                       durability='quorum', timing=dict(request_timeout_ms=5000),
                       read_consistency='at-least', database_bytes=[4096], cell_schedule='balanced')
        self.report = dict(profile=profile, scenario='healthy', run_id='run')
        layout = profile_layout(profile)
        group = layout.group(0)
        self.voter = layout.members(0, 3)[1]
        change = dict(kind='initialize', database_bytes=4096)
        self.headers = dict(command_id=hashlib.sha256(b'run:0').hexdigest()[:32] + ':1', retry_until_ms=20000)
        self.original = dict(cell=0, event='seed_invoke', input=change, input_sha256=input_digest(change), **self.headers)
        state, changed = model(None, change)
        self.receipt = dict(cell='Workload:0', incarnation='04'*16, group=group['group'],
                            group_incarnation=group['incarnation'], sequence=2, term=3, index=7,
                            state=state, changed=changed, durability='quorum', version_token='original')
        self.balance = Mock(return_value=True)
        self.failed = (503, dict(ambiguous=True, error='Failed(Runtime(DeadlineExceeded))'))
        self.follower = dict(self.receipt, served_by=self.voter)
        self.send = Mock(side_effect=[(200, self.receipt), (200, dict(self.receipt, version_token='renewed')),
                                      (200, self.follower)])

    def recover(self, wall=lambda: 1):
        return recover_seed(self.root, self.report, self.original, self.failed, self.send, balance=self.balance, wall=wall)

    def test_exact_deadline_identity_confirmation_and_assigned_follower(self):
        result = self.recover()
        self.assertEqual(result, self.receipt)
        self.assertEqual(self.send.call_count, 3)
        self.assertEqual(self.balance.call_count, 2)
        for call in self.send.call_args_list[:2]:
            self.assertEqual(call.args, (0, 'command', self.original['input'], self.headers))
        self.assertEqual(self.send.call_args.kwargs, dict(member=self.voter-1))
        self.assertEqual(self.send.call_args.args[-1], dict(min_version='original'))
        rows = [self.original, dict(event='seed_complete', cell=0, status=200, response=result, recovered=True)]
        self.report['recovered_seeds'] = [0]
        audit_seeds(self.root, self.report, rows)
        rows[1]['response'] = dict(result, index=9)
        with self.assertRaisesRegex(ValueError, 'ledger differs'):
            audit_seeds(self.root, self.report, rows)

    def test_journal_delay_cannot_renew_window(self):
        with self.assertRaisesRegex(ValueError, 'original deadline'):
            self.recover(iter([1, 1, 1, 14]).__next__)
        self.send.assert_not_called()

    def test_leaderless_group_waits_without_spending_a_command_attempt(self):
        self.balance.side_effect = [False, False, True, True]
        with patch('raft_seed.time.sleep') as sleep:
            self.recover()
        self.assertEqual(sleep.call_count, 2)
        self.assertEqual(self.send.call_count, 3)
        self.assertEqual(self.balance.call_count, 4)

    def test_probe_exhausts_original_deadline_before_receipt(self):
        with self.assertRaisesRegex(ValueError, 'leadership unavailable'):
            self.recover(iter([1, 14]).__next__)
        self.send.assert_not_called()

    def test_election_wait_has_a_monotonic_cap(self):
        self.balance.return_value = False
        with patch('raft_seed.time.monotonic', side_effect=[0, 0, 30]), patch('raft_seed.time.sleep'):
            with self.assertRaisesRegex(ValueError, 'leadership unavailable'):
                wait_for_seed_leader(0, self.balance, 300000, 12000, lambda: 1)
        self.assertEqual(self.balance.call_count, 1)

    def test_definite_rejection_is_not_retried(self):
        self.failed[1]['ambiguous'] = False
        with self.assertRaisesRegex(ValueError, 'only an ambiguous'):
            self.recover()
        self.send.assert_not_called()

    def test_changed_confirmation_stops_before_read(self):
        self.send.side_effect = [(200, self.receipt), (200, dict(self.receipt, index=8))]
        with self.assertRaisesRegex(ValueError, 'receipt changed'):
            self.recover()
        self.assertEqual(self.send.call_count, 2)

    def test_wrong_follower_refuses(self):
        self.follower['served_by'] = self.voter % 3 + 1
        with self.assertRaisesRegex(ValueError, 'follower differs'):
            self.recover()
