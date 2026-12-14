# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Known-bad histories must refuse; valid concurrent ones must pass."""

import json
import pathlib
import tempfile
import unittest

import raft_history
from raft_workload import input_digest, model

CLIENT = 'c' * 32


class History:
    """Write ledger events in order and track the reference state."""

    def __init__(self):
        self.events = []
        self.state = None
        self.offers = 0
        self.sequence = 1

    def append(self, **event):
        self.events.append({**event, 'cell': 0, 'order': len(self.events) + 1})

    def seed(self):
        body = {'kind': 'initialize'}
        self.append(event='seed_invoke', input=body, input_sha256=input_digest(body), command_id=f'{CLIENT}:1')
        self.state, changed = model(None, body)
        self.append(event='seed_complete', status=200, response=self.reply(self.state, changed, 'seed'))
        return self

    def reply(self, state, changed, token):
        return {'state': state, 'changed': changed, 'cell': 'Workload:0', 'incarnation': 'i1', 'version_token': token}

    def invoke(self, body=None, *, consistency=None, command_id=None, min_version=None):
        self.offers += 1
        offer = f'm:{self.offers}'
        if consistency is not None:
            body, operation = {'consistency': consistency}, 'query'
        else:
            operation = 'command'
            if command_id is None:
                self.sequence += 1
                command_id = f'{CLIENT}:{self.sequence}'
        extra = {} if min_version is None else {'min_version': min_version}
        self.append(event='invoke', id=offer, operation=operation, input=body, input_sha256=input_digest(body),
                    command_id=command_id or f'{CLIENT}:0', **extra)
        return offer

    def acknowledge(self, offer, state, changed=True, *, token=None, event='complete'):
        operation = next(e['operation'] for e in self.events if e.get('id') == offer)
        self.append(event=event, id=offer, operation=operation, status=200, outcome='completed',
                    response=self.reply(state, changed, token or offer))

    def settle(self, offer, outcome):
        operation = next(e['operation'] for e in self.events if e.get('id') == offer)
        self.append(event='complete', id=offer, operation=operation, status=None if outcome == 'ambiguous' else 503,
                    outcome=outcome, response={})

    def write(self, value, *, expected_revision=None):
        """One acknowledged, non-overlapping set command."""
        body = self.set(value, expected_revision)
        offer = self.invoke(body)
        self.state, changed = model(self.state, body)
        self.acknowledge(offer, self.state, changed)
        return offer

    def set(self, value, expected_revision=None):
        revision = self.state['revision'] if expected_revision is None else expected_revision
        return {'kind': 'set', 'value': value, 'payload': str(value), 'expected_revision': revision}

    def check(self, **options):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / 'operations.jsonl'
            path.write_text(''.join(json.dumps(event) + '\n' for event in self.events))
            return raft_history.check(path, **options)


def replica(state, node=1):
    return {'cell': 0, 'node': node, 'response': {'state': state}}


class RaftHistoryTests(unittest.TestCase):
    def refuses(self, history, pattern, **options):
        with self.assertRaisesRegex(raft_history.HistoryError, pattern):
            history.check(**options)

    def test_serial_history_passes(self):
        history = History().seed()
        history.write(10)
        read = history.invoke(consistency='linearizable')
        history.acknowledge(read, history.state)
        result = history.check(replicas=[replica(history.state, node) for node in (1, 2, 3)])
        self.assertEqual((result['commands'], result['reads'], result['final_observations']), (2, 1, 3))

    def test_history_detects_lost_ack(self):
        history = History().seed()
        before = history.state
        history.write(10)
        with self.subTest('recovered state lacks the acknowledged effect'):
            self.refuses(history, 'final state on node 2', replicas=[replica(history.state), replica(before, 2)])
        with self.subTest('a later strong read lacks the acknowledged effect'):
            read = history.invoke(consistency='linearizable')
            history.acknowledge(read, before)
            self.refuses(history, 'no valid order')

    def test_history_detects_changed_receipt(self):
        history = History().seed()
        body = history.set(10)
        after, _ = model(history.state, body)
        first = history.invoke(body, command_id=f'{CLIENT}:2')
        history.acknowledge(first, after)
        retry = history.invoke(body, command_id=f'{CLIENT}:2')
        history.acknowledge(retry, {**after, 'left': 11, 'right': 999989})
        self.refuses(history, 'different results across retries')

    def test_history_detects_stale_strong_read(self):
        history = History().seed()
        before = history.state
        history.write(10)
        read = history.invoke(consistency='linearizable')
        history.acknowledge(read, before)
        self.refuses(history, 'no valid order')

    def test_strong_read_may_observe_either_side_of_an_overlapping_write(self):
        for observe_new in (False, True):
            with self.subTest(observe_new=observe_new):
                history = History().seed()
                before = history.state
                body = history.set(10)
                after, _ = model(before, body)
                write = history.invoke(body)
                read = history.invoke(consistency='linearizable')
                history.acknowledge(read, after if observe_new else before)
                history.acknowledge(write, after)
                history.check(replicas=[replica(after)])

    def test_strong_reads_cannot_go_backwards(self):
        history = History().seed()
        before = history.state
        body = history.set(10)
        after, _ = model(before, body)
        write = history.invoke(body)
        first = history.invoke(consistency='linearizable')
        history.acknowledge(first, after)
        second = history.invoke(consistency='linearizable')
        history.acknowledge(second, before)
        history.acknowledge(write, after)
        self.refuses(history, 'no valid order')

    def test_history_accepts_ambiguous_commit(self):
        for committed in (False, True):
            with self.subTest(committed=committed):
                history = History().seed()
                before = history.state
                body = history.set(10)
                after, _ = model(before, body)
                history.settle(history.invoke(body), 'ambiguous')
                observed = after if committed else before
                read = history.invoke(consistency='linearizable')
                history.acknowledge(read, observed)
                result = history.check(replicas=[replica(observed)])
                self.assertEqual(result['unacknowledged_commands'], 1)

    def test_ambiguous_commit_keeps_receipt_idempotency(self):
        history = History().seed()
        body = {'kind': 'transfer', 'value': 5, 'payload': 'p', 'expected_revision': 0}
        once, _ = model(history.state, body)
        history.settle(history.invoke(body, command_id=f'{CLIENT}:2'), 'ambiguous')
        retry = history.invoke(body, command_id=f'{CLIENT}:2')
        with self.subTest('the retry returns the one committed result'):
            history.acknowledge(retry, once)
            history.check(replicas=[replica(once)])
        with self.subTest('the effect cannot be applied twice'):
            twice = {**once, 'revision': 2, 'left': once['left'] - 5, 'right': once['right'] + 5}
            self.refuses(history, 'final state', replicas=[replica(twice)])

    def test_recovered_command_resolves_its_ambiguity(self):
        history = History().seed()
        body = history.set(10)
        after, _ = model(history.state, body)
        offer = history.invoke(body)
        history.settle(offer, 'ambiguous')
        history.acknowledge(offer, after, event='recovered')
        history.check(replicas=[replica(after)])
        self.refuses(history, 'final state', replicas=[replica(model(None, {'kind': 'initialize'})[0])])

    def test_ambiguous_command_cannot_take_effect_before_its_invocation(self):
        history = History().seed()
        body = history.set(10)
        after, _ = model(history.state, body)
        read = history.invoke(consistency='linearizable')
        history.acknowledge(read, after)
        history.settle(history.invoke(body), 'ambiguous')
        self.refuses(history, 'no valid order')

    def test_rejected_command_must_not_take_effect(self):
        history = History().seed()
        body = history.set(10)
        after, _ = model(history.state, body)
        history.settle(history.invoke(body), 'rejected')
        self.refuses(history, 'final state', replicas=[replica(after)])
        history.check(replicas=[replica(after)], rejections_ambiguous=True)

    def test_one_identity_cannot_commit_two_inputs(self):
        history = History().seed()
        first = history.set(10)
        after_first, _ = model(history.state, first)
        second = history.set(20, expected_revision=1)
        after_both, _ = model(after_first, second)
        history.settle(history.invoke(first, command_id=f'{CLIENT}:2'), 'ambiguous')
        # This acknowledgement is only reachable after the first input commits.
        other = history.invoke(second, command_id=f'{CLIENT}:2')
        history.acknowledge(other, after_both)
        self.refuses(history, 'no valid order')

    def test_stale_read_must_be_a_real_prefix(self):
        history = History().seed()
        initial = history.state
        history.write(10)
        history.write(20)
        old = history.invoke(consistency='stale')
        history.acknowledge(old, initial)
        history.check()
        invented = history.invoke(consistency='stale')
        history.acknowledge(invented, {**initial, 'left': 7, 'right': 999993})
        self.refuses(history, 'no valid order')

    def test_stale_read_cannot_observe_the_future(self):
        history = History().seed()
        body = history.set(10)
        after, _ = model(history.state, body)
        read = history.invoke(consistency='stale')
        history.acknowledge(read, after)
        write = history.invoke(body)
        history.acknowledge(write, after)
        self.refuses(history, 'no valid order')

    def test_at_least_read_must_cover_its_token(self):
        history = History().seed()
        initial = history.state
        token = history.write(10)
        covered = history.invoke(consistency='at-least', min_version=token)
        history.acknowledge(covered, history.state)
        history.check()
        behind = history.invoke(consistency='at-least', min_version=token)
        history.acknowledge(behind, initial)
        self.refuses(history, 'no valid order')
        unknown = History().seed()
        unknown.invoke(consistency='at-least', min_version='forged')
        unknown.acknowledge('m:1', unknown.state)
        self.refuses(unknown, 'unknown version token')

    def test_concurrent_conditional_writes_have_one_winner(self):
        history = History().seed()
        first, second = history.set(10), history.set(20)
        won, _ = model(history.state, second)
        a, b = history.invoke(first), history.invoke(second)
        history.acknowledge(a, won, changed=False)
        history.acknowledge(b, won)
        history.check(replicas=[replica(won)])
        both = History().seed()
        a, b = both.invoke(first), both.invoke(second)
        both.acknowledge(a, model(both.state, first)[0])
        both.acknowledge(b, won)
        self.refuses(both, 'no valid order')

    def test_malformed_ledgers_refuse(self):
        gap = History().seed()
        gap.events[1]['order'] = 5
        self.refuses(gap, 'order gap')
        altered = History().seed()
        altered.invoke(altered.set(10))
        altered.events[-1]['input']['value'] = 11
        self.refuses(altered, 'digest')
        scope = History().seed()
        scope.write(10)
        scope.events[-1]['response']['incarnation'] = 'i2'
        self.refuses(scope, 'another history')
        failed = History().seed()
        failed.settle(failed.invoke(failed.set(10)), 'failed')
        self.refuses(failed, 'not a proven refusal')
        violation = History().seed()
        violation.write(10)
        violation.events[-1]['violation'] = 'client saw a wrong result'
        self.refuses(violation, 'client-observed violation')

    def test_exhausted_budget_is_inconclusive(self):
        history = History().seed()
        for value in range(1, 6):
            history.write(value)
        self.refuses(history, 'inconclusive', budget=3)

    def test_long_history_with_unresolved_commands_stays_tractable(self):
        history = History().seed()
        for value in range(1, 1501):
            if value % 50 == 0:
                # Never commits: its expected revision is already stale.
                history.settle(history.invoke(history.set(value, expected_revision=0)), 'ambiguous')
            history.write(value % 1000)
            if value % 7 == 0:
                read = history.invoke(consistency='linearizable')
                history.acknowledge(read, history.state)
        result = history.check(replicas=[replica(history.state)])
        self.assertEqual(result['commands'], 1501)
        self.assertEqual(result['unacknowledged_commands'], 30)


if __name__ == '__main__':
    unittest.main()
