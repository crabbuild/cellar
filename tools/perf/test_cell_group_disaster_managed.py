# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Managed CG-13 driver logic that needs no voter process."""
import unittest
import urllib.error

import cell_group_disaster_driver as driver
import cell_group_disaster_managed as managed
from managed_group_voter import VoterFailure

GROUP = {'group_id': '31' * 16, 'incarnation_id': '41' * 16}
SOURCE = {'group': GROUP, 'history': managed.history_text(GROUP), 'cells': ['Counter:c00001'],
          'slots': [1, 2, 3], 'members': {1: 1, 2: 2, 3: 3}}


def failure(status=None, reply=None, cause=None):
    try:
        try:
            if cause is not None:
                raise cause
            raise OSError('lost reply')
        except OSError as error:
            raise VoterFailure('voter refused', status=status, reply=reply) from (error if status is None else None)
    except VoterFailure as error:
        return error


class Voter:
    def __init__(self, scenario, slot):
        self.scenario, self.slot = scenario, slot

    def call(self, action, timeout=5):
        self.scenario.calls.append((self.slot, action['action']))
        reply = self.scenario.replies[action['action']]
        if callable(reply):
            reply = reply(self.slot, action)
        if isinstance(reply, VoterFailure):
            raise reply
        return reply


class Scenario:
    """Scripted managed voters; status names member 2 (slot 2) the ready leader."""

    def __init__(self, replies):
        self.replies, self.calls = {'status': lambda slot, _: {'ready': True, 'leader': 2}, **replies}, []

    def voter(self, generation, slot):
        return Voter(self, slot)

    def status(self, generation, slot, group, timeout=5):
        return self.voter(generation, slot).call({'action': 'status'})

    def incarnation(self, cell):
        return list(bytes.fromhex(GROUP['incarnation_id']))


WRITE = {'result': (7).to_bytes(8, 'big').hex(), 'version': 9, 'token': 't', 'durability': 's3',
         'group': list(bytes.fromhex(GROUP['group_id'])), 'incarnation': list(bytes.fromhex(GROUP['incarnation_id']))}


class Classification(unittest.TestCase):
    def test_only_definite_sdk_refusals_count_as_refused(self):
        refused = urllib.error.URLError(ConnectionRefusedError(61, 'refused'))
        for error, expected in [
                (failure(cause=refused), 'refused'),
                (failure(cause=TimeoutError('timed out')), 'ambiguous'),
                (failure(503, {'error': 'x', 'ambiguous': True}), 'ambiguous'),
                (failure(503, {'error': 'x', 'ambiguous': False}), 'refused'),
                (failure(503, {'error': 'data lane busy', 'outcome': 'not_submitted'}), 'refused'),
                (failure(409, {'error': 'different voter process', 'outcome': 'not_submitted'}), 'refused'),
                (failure(503, {'error': 'NotLeader { leader: Some(2) }', 'ambiguous': None}), 'refused'),
                (failure(503, {'error': 'domain closed or control deadline expired', 'outcome': 'unknown'}),
                 'ambiguous'),
                (failure(401, {'error': 'unauthorized'}), 'failed')]:
            with self.subTest(reply=error.reply, cause=error.__cause__):
                self.assertEqual(managed.classify(error)[0], expected)


class Backend(unittest.TestCase):
    def backend(self, replies):
        scenario = Scenario(replies)
        return managed.Backend(scenario, 0, {'Counter:c00001': SOURCE}, managed.collections.Counter()), scenario

    def test_writes_report_the_witness_history_and_reach_the_leader(self):
        backend, scenario = self.backend({'write': WRITE})
        reply = backend.write('Counter:c00001', driver.new_identity())
        self.assertEqual(reply, {'value': 7, 'version': 9, 'durability': 's3', 'history': SOURCE['history'],
                                 'token': 't'})
        self.assertEqual(scenario.calls[-1], (2, 'write'))

    def test_a_replay_repeats_the_original_request(self):
        requests = []
        backend, _ = self.backend({'write': lambda slot, action: requests.append(action) or WRITE})
        identity = driver.new_identity()
        backend.write('Counter:c00001', identity)
        self.assertEqual(backend.replay('Counter:c00001', identity),
                         {'value': 7, 'durability': 's3', 'history': SOURCE['history']})
        self.assertEqual(requests[0], requests[1])

    def test_a_refusal_forgets_the_leader_and_ambiguity_does_not(self):
        backend, _ = self.backend({'write': failure(503, {'error': 'x', 'ambiguous': False})})
        with self.assertRaises(driver.Refused):
            backend.write('Counter:c00001', driver.new_identity())
        self.assertEqual(backend.leaders, {})
        backend, _ = self.backend({'write': failure(503, {'error': 'x', 'ambiguous': True})})
        with self.assertRaises(driver.Ambiguous):
            backend.write('Counter:c00001', driver.new_identity())
        self.assertEqual(backend.leaders, {SOURCE['history']: 2})

    def test_no_ready_leader_is_a_refusal(self):
        backend, _ = self.backend({'status': lambda slot, _: {'ready': False, 'leader': 2}})
        with self.assertRaises(driver.Refused):
            backend.read('Counter:c00001')

    def test_old_tokens_are_refused_only_by_wrong_history(self):
        backend, scenario = self.backend({'read': failure(503, {'error': 'WrongHistory'})})
        self.assertFalse(backend.probe('Counter:c00001', 'old'))
        scenario.replies['read'] = failure(503, {'error': 'DeadlineExceeded'})
        with self.assertRaisesRegex(ValueError, 'definite refusal'):
            backend.probe('Counter:c00001', 'old')
        scenario.replies['read'] = WRITE
        self.assertTrue(backend.probe('Counter:c00001', 'old'))


if __name__ == '__main__':
    unittest.main()
