# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Bounded open-loop workload and fsynced per-run operation ledger.

The scheduler keeps the original arrival schedule under load. No mutation is
retried. An ambiguous cell is quarantined; it cannot receive a new sequence.
"""
import base64
import concurrent.futures
import hashlib
import itertools
import json
import math
import os
import queue
import random
import threading
import time

from raft_groups import BalancedSchedule
from raft_history import indexes, record_offer


class Ledger:
    def __init__(self, path):
        self.stream = open(path, 'x', encoding='utf-8')
        self.lock = threading.Lock()
        self.order = 0

    def append(self, record):
        with self.lock:
            self.order += 1
            self.stream.write(json.dumps({**record, 'order': self.order}, sort_keys=True) + '\n')
            self.stream.flush()
            os.fsync(self.stream.fileno())
            return self.order

    def close(self):
        self.stream.close()


class BatchedLedger(Ledger):
    """Share a sync among concurrent callers while keeping append durable."""

    MAX_BATCH = 32
    GATHER_SECONDS = 0
    GATHER_RECORDS = 1

    def __init__(self, path):
        super().__init__(path)
        try:
            parent = os.open(os.path.dirname(os.path.abspath(path)), os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(parent)
            finally:
                os.close(parent)
        except BaseException:
            super().close()
            raise
        self.ready = threading.Condition(self.lock)
        # Enqueuing a record cannot advance the durable prefix. Wake sync
        # waiters only after a flush, even when arrivals outpace the disk.
        self.durable = threading.Condition(self.lock)
        self.pending = []
        self.gather = False
        self.synced = 0
        self.flushing = False
        self.closed = False
        self.failure = None

    def _enqueue(self, record):
        if self.closed or self.failure is not None:
            raise OSError('operation ledger unavailable') from self.failure
        order = self.order + 1
        self.pending.append(json.dumps({**record, 'order': order}, sort_keys=True) + '\n')
        self.order = order
        if self.GATHER_SECONDS and record.get('event') in ('invoke', 'complete'):
            self.gather = True
        self.ready.notify_all()
        return order

    def _sync_through(self, order):
        while self.synced < order:
            if self.failure is not None:
                raise OSError('operation ledger sync failed') from self.failure
            if self.flushing:
                self.durable.wait()
            else:
                self._flush()

    def append(self, record):
        with self.ready:
            order = self._enqueue(record)
            self._sync_through(order)
            return order

    def buffer_rejection(self, record):
        """Only unsent arrivals can wait for the next batch or phase barrier."""
        if record['event'] != 'reject':
            raise ValueError('only generator rejections may be buffered')
        with self.ready:
            order = self._enqueue(record)
            if len(self.pending) >= self.MAX_BATCH:
                self._sync_through(order)

    def sync(self):
        with self.ready:
            self._sync_through(self.order)

    def _flush(self):
        # Called with the condition held. Records accepted during I/O belong
        # to a later sync, so acknowledgement uses the detached batch size.
        self.flushing = True
        try:
            # Healthy distributed load has many concurrent arrivals. Bound
            # journal sync frequency without adding any wait to serial seeds.
            if self.gather and len(self.pending) < self.GATHER_RECORDS:
                self.ready.wait_for(lambda: len(self.pending) >= self.GATHER_RECORDS,
                                    timeout=self.GATHER_SECONDS)
            batch = self.pending[:self.MAX_BATCH]
            del self.pending[:len(batch)]
            self.ready.release()
            try:
                self.stream.write(''.join(batch))
                self.stream.flush()
                os.fsync(self.stream.fileno())
            finally:
                self.ready.acquire()
        except BaseException as error:
            self.failure = error
            raise
        else:
            self.synced += len(batch)
        finally:
            self.flushing = False
            self.durable.notify_all()

    def close(self):
        with self.ready:
            self.closed = True
            try:
                while self.failure is None and self.synced < self.order:
                    if self.flushing:
                        self.durable.wait()
                    else:
                        self._flush()
            finally:
                self.stream.close()


class DistributedLedger(BatchedLedger):
    """Allow a short gather interval only in the balanced local profile."""

    MAX_BATCH = 128
    GATHER_SECONDS = .008
    GATHER_RECORDS = 24


class WorkloadViolation(ValueError):
    """A successful response contradicted the expected operation history."""


def input_digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def arrival_count(seconds, rate):
    return math.ceil(seconds * rate)


def payload_for(profile, phase, index, size):
    if profile.get('payload_pattern', 'repeated') == 'repeated':
        return 'x' * size
    seed = f"{profile['seed']}:{phase}:{index}:payload".encode()
    return base64.b64encode(hashlib.shake_256(seed).digest(size)).decode()[:size]


def model(state, operation):
    """Independent noncommutative reference transition, including failed CAS."""
    if operation['kind'] == 'initialize':
        if state is not None:
            raise ValueError('cell already initialized')
        return {'revision': 0, 'left': 1000000, 'right': 0, 'payload_sha256': hashlib.sha256(b'').hexdigest()}, True
    if state is None:
        raise ValueError('uninitialized cell')
    if state['revision'] != operation['expected_revision']:
        return dict(state), False
    left = operation['value'] if operation['kind'] == 'set' else state['left'] - operation['value']
    if not 0 <= left <= 1000000:
        return dict(state), False
    return {'revision': state['revision'] + 1, 'left': left, 'right': 1000000 - left,
            'payload_sha256': hashlib.sha256(operation['payload'].encode()).hexdigest()}, True


def raft_position(response):
    return {"version_token": response["version_token"], "index": response["index"]}


def run_load(profile, phase, seconds, state, ledger, send, run_id, *, clock=time.monotonic,
             sleep=time.sleep, position=raft_position, on_start=None, enforce_scheduled_deadline=False):
    """send(cell, command|query, body, headers) -> (HTTP status, decoded body).

    Invocation records reach disk before send. The bounded executor has no
    unbounded input queue: it receives at most max_inflight unfinished work.
    Per-cell serialization makes acknowledged transition verification exact.
    """
    arrival = profile['arrival']
    rate = arrival['rate_per_second']
    limit = arrival['max_inflight']
    rng = random.Random(f"{profile['seed']}:{phase}")
    schedule = BalancedSchedule(profile) if profile.get('cell_schedule') == 'balanced' else None
    active = profile['cells']['active']
    hot = max(1, math.ceil(active * profile['skew']['hot_fraction']))
    batch_rejections = schedule is not None and isinstance(ledger, BatchedLedger)
    reject = ledger.buffer_rejection if batch_rejections else ledger.append
    lock = threading.Lock()
    busy, blocked = set(), {cell for cell, value in state.items() if value.get('blocked')}
    pending = set()
    finished = queue.SimpleQueue()
    began = clock()
    offered = arrival_count(seconds, rate)
    counters = {key: 0 for key in ('offered', 'submitted', 'completed', 'rejected', 'ambiguous', 'failed', 'timed_out', 'generator_rejected')}
    if on_start is not None:
        on_start(began)

    def execute(item, headers, body):
        cell = item['cell']
        started = clock()
        ledger.append({**item, 'event': 'invoke', 'invoke_seconds': started - began,
                       'input': body, 'input_sha256': input_digest(body), **headers})
        # Fsync time is included in schedule-to-completion latency. Keep wire
        # service time distinct; neither can hide generator scheduling delays.
        sent = clock()
        timed_out = False
        violation = None
        dispatch_timing = {}
        try:
            if enforce_scheduled_deadline:
                deadline = began + item['scheduled_seconds'] + profile['timing']['request_timeout_ms'] / 1000
                headers = {**headers, 'deadline_monotonic_seconds': deadline, 'dispatch_timing_ms': dispatch_timing}
            code, response = send(cell, item['operation'], body, headers)
        except WorkloadViolation as error:
            violation = str(error)
            code, response = None, {'response_error': violation}
        except Exception as error:
            timed_out = isinstance(error, TimeoutError) or isinstance(getattr(error, 'reason', None), TimeoutError)
            code, response = None, {'transport_error': type(error).__name__}
        completed = clock()
        outcome = 'completed' if code == 200 else 'rejected'
        if code is None or (isinstance(response, dict) and response.get('ambiguous')):
            outcome = 'ambiguous' if item['operation'] == 'command' else 'failed'
        with lock:
            if code == 200:
                if item['operation'] == 'command':
                    expected, changed = model(state[cell]['state'], body)
                    if response.get('state') != expected or response.get('changed') != changed or response.get('durability') != profile['durability']:
                        violation = 'command result or achieved durability differs from reference'
                    else:
                        state[cell]['state'] = expected
                        state[cell]['next_sequence'] += 1
                        state[cell].update(position(response))
                elif profile['read_consistency'] in ('at-least', 'linearizable', 'owner') and response.get('state') != state[cell]['state']:
                    violation = 'query differs from the preceding acknowledged state'
            if outcome == 'ambiguous' or violation:
                blocked.add(cell)
                state[cell]['blocked'] = True
            counters[outcome] += 1
            counters['timed_out'] += int(timed_out)
        # Keep the cell reserved until its completion record is durable.
        ledger.append({**item, 'event': 'complete', 'outcome': outcome, 'status': code,
                       'response': response, 'violation': violation, 'timed_out': timed_out,
                       'sent_seconds': sent - began, 'complete_seconds': completed - began, 'wire_ms': (completed - sent) * 1000,
                       'dispatch_delay_ms': (started - began - item['scheduled_seconds']) * 1000,
                       'invocation_sync_ms': (sent - started) * 1000,
                       'latency_ms': (completed - began - item['scheduled_seconds']) * 1000,
                       **({'dispatch_timing_ms': dispatch_timing} if dispatch_timing else {})})
        with lock:
            busy.remove(cell)
        if violation:
            raise ValueError(violation)

    with concurrent.futures.ThreadPoolExecutor(max_workers=limit) as executor:
        for index in range(offered):
            scheduled = index / rate
            sleep(max(0, began + scheduled - clock()))
            if schedule is not None:
                cell, operation = schedule.arrival(index)
            else:
                cell = rng.randrange(hot) if rng.random() < profile['skew']['hot_probability'] else rng.randrange(active)
                operation = 'query' if rng.random() < profile['read_fraction'] else 'command'
            # Draw the full offered operation before admission. A busy cell or
            # slow response must not change later RNG draws and workload skew.
            change = None
            if operation == 'command':
                payload = payload_for(profile, phase, index, rng.choice(profile['write_bytes']))
                change = {'kind': rng.choice(['transfer', 'set']),
                          'value': rng.randint(0, 1000000), 'payload': payload}
            item = {'phase': phase, 'id': f'{phase}:{index}', 'cell': cell,
                    'operation': operation, 'scheduled_seconds': scheduled}
            with lock:
                counters['offered'] += 1
                reason = ('scheduler_late' if (clock() - began - scheduled) * 1000 > arrival['max_lateness_ms'] else
                          'ambiguous_cell' if cell in blocked else
                          'cell_busy' if cell in busy else
                          'inflight_limit' if len(busy) >= limit else None)
                if reason is None:
                    busy.add(cell)
                    counters['submitted'] += 1
                    current = dict(state[cell])
                else:
                    counters['generator_rejected'] += 1
            if reason:
                reject({**item, 'event': 'reject', 'reason': reason})
                continue
            headers = {'retry_until_ms': int(time.time() * 1000) + profile['timing']['retry_window_ms'],
                       'command_id': f"{hashlib.sha256(f'{run_id}:{cell}'.encode()).hexdigest()[:32]}:{current['next_sequence']}"}
            if operation == 'query':
                if 'version_token' in current:
                    headers['min_version'] = current['version_token']
                body = {'consistency': profile['read_consistency']}
            else:
                body = {**change, 'expected_revision': current['state']['revision']}
            future = executor.submit(execute, item, headers, body)
            pending.add(future)
            future.add_done_callback(finished.put)
            # Drain completed work without taking every pending future's
            # lock on every arrival. The scheduler is the only consumer.
            while True:
                try:
                    done = finished.get_nowait()
                except queue.Empty:
                    break
                pending.remove(done)
                done.result()
        sleep(max(0, began + seconds - clock()))
        for future in pending:
            future.result()
    if batch_rejections:
        ledger.sync()
    return {**counters, 'offered_seconds': seconds, 'started_monotonic_seconds': began, 'elapsed_seconds': clock() - began,
            'blocked_cells': sorted(blocked)}


def reconcile(path, *, resolutions=(), sustained=False):
    with indexes(path, sustained) as (offers, tokens, prefixes):
        return _replay(path, resolutions, offers, tokens, prefixes)


def _replay(path, resolutions, seen, token_scopes, prefixes):
    """Replay this runner's per-cell serialized history from durable invocations.

    This is deliberately narrower than the MR-15 concurrent linearizability
    checker. An ambiguity requires independently verified post-measurement
    resolution; the original cell remains quarantined until then. Overlapping
    per-cell invocations always refuse reconciliation.
    """
    states, seeds, pending, busy = {}, {}, {}, set()
    quarantined = set()
    recovered = 0
    order = 0
    commands = queries = 0
    def prefix(cell, sequence):
        return json.dumps((cell, sequence))

    def check_token(reply):
        token = reply['version_token']
        if not isinstance(token, str) or not token:
            raise ValueError('successful response lacks its logical version token')
        # Tokens are opaque to this workload verifier. Retain bounded-size
        # fingerprints, so replay cannot borrow a token already observed on
        # another cell or a different version of the same cell.
        fingerprint = hashlib.sha256(token.encode()).digest()
        scope = json.dumps((reply['cell'], reply['incarnation'], reply['sequence']))
        if token_scopes.setdefault(fingerprint, scope) != scope:
            raise ValueError('version token reused across logical cell versions')

    with open(path) as stream:
        for event in itertools.chain((json.loads(line) for line in stream), resolutions):
            order += 1
            if event['order'] != order:
                raise ValueError('ledger order gap')
            cell = event['cell']
            kind = event['event']
            if kind == 'seed_invoke':
                if cell in seeds or cell in states or input_digest(event['input']) != event['input_sha256']:
                    raise ValueError('invalid seed invocation')
                seeds[cell] = event
            elif kind == 'seed_complete':
                invocation = seeds.pop(cell)
                expected, changed = model(None, invocation['input'])
                reply = event['response']
                if (event['status'] != 200 or reply['state'] != expected or reply['changed'] != changed
                        or reply['cell'] != f'Workload:{cell}' or reply['sequence'] != 2):
                    raise ValueError('seed result mismatch')
                check_token(reply)
                states[cell] = {'state': expected, 'index': reply['index'], 'next_sequence': 2,
                                'client': invocation['command_id'].split(':')[0], 'group': reply['group'],
                                'incarnation': reply['incarnation'], 'group_incarnation': reply['group_incarnation'],
                                'cell': reply['cell'], 'sequence': reply['sequence'], 'durability': reply['durability'],
                                'version_token': reply['version_token']}
                prefixes.setdefault(prefix(cell, reply['sequence']), json.dumps(expected, sort_keys=True))
                commands += 1
            elif kind in ('invoke', 'reject'):
                key = event['id']
                if cell not in states:
                    raise ValueError('duplicate offered identity or unseeded cell')
                record_offer(seen, key)
                if kind == 'reject':
                    continue
                if cell in busy or input_digest(event['input']) != event['input_sha256']:
                    raise ValueError('overlapping cell invocation or changed input')
                busy.add(cell)
                pending[key] = event
            elif kind in ('complete', 'recovered'):
                if (kind == 'recovered') != (event['id'] in quarantined):
                    raise ValueError('unexpected logical recovery completion')
                invocation = pending[event['id']]
                if invocation['cell'] != cell or invocation['operation'] != event['operation'] or event.get('violation'):
                    raise ValueError('completion identity or recorded violation')
                current = states[cell]
                if event['outcome'] == 'ambiguous':
                    if not resolutions or event['operation'] != 'command' or kind != 'complete':
                        raise ValueError('ambiguous history requires a separate reconciliation drill')
                    quarantined.add(event['id'])
                    continue
                if kind == 'recovered':
                    if event['status'] != 200 or event['outcome'] != 'completed':
                        raise ValueError('recovery did not return an acknowledged result')
                    quarantined.remove(event['id'])
                    recovered += 1
                pending.pop(event['id'])
                busy.remove(cell)
                if event['status'] != 200:
                    if event['outcome'] != 'rejected' and not (event['operation'] == 'query' and event['outcome'] == 'failed'):
                        raise ValueError('response outcome mismatch')
                    continue
                if event['outcome'] != 'completed':
                    raise ValueError('successful response outcome mismatch')
                reply = event['response']
                if any(reply[key] != current[key] for key in ('cell', 'group', 'group_incarnation', 'incarnation')):
                    raise ValueError('wrong history scope')
                check_token(reply)
                if event['operation'] == 'command':
                    expected, changed = model(current['state'], invocation['input'])
                    if (invocation['command_id'] != f"{current['client']}:{current['next_sequence']}" or
                            reply['state'] != expected or reply['changed'] != changed or
                            reply['index'] <= current['index'] or reply['sequence'] != current['sequence'] + 1
                            or reply['durability'] != current['durability']):
                        raise ValueError('command sequence, transition or durability mismatch')
                    current.update(state=expected, index=reply['index'], sequence=reply['sequence'], version_token=reply['version_token'], next_sequence=current['next_sequence']+1)
                    prefixes.setdefault(prefix(cell, reply['sequence']), json.dumps(expected, sort_keys=True))
                    commands += 1
                else:
                    consistency = invocation['input']['consistency']
                    if consistency in ('at-least', 'linearizable'):
                        if (reply['state'] != current['state'] or reply['index'] < current['index']
                                or reply['sequence'] != current['sequence']):
                            raise ValueError('query does not cover preceding write')
                        if consistency == 'at-least' and invocation['min_version'] != current['version_token']:
                            raise ValueError('query minimum token mismatch')
                    elif prefixes.get(prefix(cell, reply['sequence'])) != json.dumps(reply['state'], sort_keys=True):
                        raise ValueError('stale query is not an acknowledged prefix')
                    queries += 1
            else:
                raise ValueError('unknown ledger event')
    if seeds or pending or busy or quarantined:
        raise ValueError('incomplete ledger')
    return {'commands_including_seed': commands, 'queries': queries, 'cells': len(states),
            **({'recovered_commands': recovered} if resolutions else {}),
            'final': states}
