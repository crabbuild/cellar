# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Shared CG-13 scenario driver machinery: ledger, open-loop load and evidence.

A driver supplies a backend for its deployment's node protocol and records what
`cell_group_disaster.verify_scenario` replays. Nothing here chooses arrivals,
retries a mutation under a new identity or fills in a missing observation. An
operation the backend cannot classify completes as `failed`.
"""
import concurrent.futures
import json
import os
from pathlib import Path
import secrets
import threading
import time

from cell_group_resources import save
from raft_run import require

WRITE_REPLY = ('value', 'version', 'durability', 'history', 'token')
READ_REPLY = ('value', 'version', 'history')
REPLAY_REPLY = ('value', 'durability', 'history')


class Refused(Exception):
    """The deployment definitely did not apply the operation."""


class Ambiguous(Exception):
    """The operation may have been applied; its outcome is unknown."""


def new_identity():
    """A fresh client per write, so concurrent writes never leave a sequence gap."""
    return secrets.token_hex(16) + ':1'


def identity_parts(identity):
    client, sequence = identity.split(':')
    require(len(client) == 32 and sequence == '1', 'invalid command identity')
    return bytes.fromhex(client), int(sequence)


def layout(cohort):
    """The frozen source layout: group g owns the g-th run of routed cells on slots g+1..g+3."""
    from cell_group_disaster import cell_names, routing_order
    cells, occupancy, nodes = routing_order(cell_names(cohort['cells'])), cohort['occupancy'], cohort['nodes']
    groups = [{'cells': cells[index * occupancy:(index + 1) * occupancy],
               'slots': [1 + (index + offset) % nodes for offset in range(3)]}
              for index in range(len(cells) // occupancy)]
    parent = groups[cohort['split']['group']]
    middle = parent['cells'].index(cohort['split']['pivot'])
    children = [{'cells': parent['cells'][:middle], 'slots': list(parent['slots'])},
                {'cells': parent['cells'][middle:], 'slots': list(parent['slots'])}]
    return groups, children


class Ledger:
    """Append-only scenario ledger; order and clock are assigned under one lock.

    Its first event declares the deployment platform, so a development run's
    ledger can never pass as campaign evidence.
    """

    def __init__(self, path, platform):
        self.path = Path(path)
        self._lock = threading.Lock()
        self._order = 0
        self._stream = open(self.path, 'x', encoding='utf-8')
        self.append('platform', platform=platform)

    def append(self, event, **fields):
        with self._lock:
            self._order += 1
            row = {'order': self._order, 'monotonic_ns': time.monotonic_ns(), 'event': event, **fields}
            self._stream.write(json.dumps(row, sort_keys=True, separators=(',', ':'), allow_nan=False) + '\n')
            self._stream.flush()
            return row

    def close(self):
        with self._lock:
            if not self._stream.closed:
                self._stream.flush()
                os.fsync(self._stream.fileno())
                self._stream.close()


class Witness:
    """Launch and fence authority events, stamped with the ledger's clock."""

    def __init__(self):
        self._lock = threading.Lock()
        self.events = []

    def record(self, event, **fields):
        with self._lock:
            row = {'event': event, 'monotonic_ns': time.monotonic_ns(), **fields}
            self.events.append(row)
            return row


def reply_fields(reply, names):
    require(isinstance(reply, dict) and set(reply) == set(names), 'backend reply has unexpected fields')
    return reply


class Operations:
    """Invoke-complete pairs with one classification for every phase."""

    def __init__(self, ledger, backend, errors):
        self.ledger, self.backend, self.errors = ledger, backend, errors
        self._lock = threading.Lock()
        # cell -> (invocation order, invocation id, identity, token) of the latest
        # acknowledged load write in invocation order, as the verifier selects it.
        self.latest = {}

    @staticmethod
    def fields(operation, identity):
        if operation == 'write':
            return {'identity': identity, 'delta': 1}
        if operation == 'read':
            return {'consistency': 'linearizable'}
        return {'identity': identity}

    def invoke(self, identifier, cell, phase, operation, identity=None, extra=None):
        fields = {'id': identifier, 'cell': cell, 'phase': phase, 'operation': operation,
                  **self.fields(operation, identity), **(extra or {})}
        return self.ledger.append('invoke', **fields)

    def complete(self, invocation):
        cell, operation = invocation['cell'], invocation['operation']
        try:
            if operation == 'write':
                reply = reply_fields(self.backend.write(cell, invocation['identity']), WRITE_REPLY)
            elif operation == 'read':
                reply = reply_fields(self.backend.read(cell), READ_REPLY)
            else:
                reply = reply_fields(self.backend.replay(cell, invocation['identity']), REPLAY_REPLY)
        except Refused:
            return self.ledger.append('complete', id=invocation['id'], outcome='refused')
        except Ambiguous:
            return self.ledger.append('complete', id=invocation['id'], outcome='ambiguous')
        except Exception as error:  # Every unclassified failure is an unexpected error.
            with self._lock:
                self.errors.append(f"{invocation['id']}: {type(error).__name__}: {error}"[:512])
            return self.ledger.append('complete', id=invocation['id'], outcome='failed')
        row = self.ledger.append('complete', id=invocation['id'], outcome='acknowledged', **reply)
        if operation == 'write' and invocation['phase'] == 'load':
            with self._lock:
                current = self.latest.get(cell)
                if current is None or current[0] < invocation['order']:
                    self.latest[cell] = (invocation['order'], invocation['id'], invocation['identity'], reply['token'])
        return row

    def call(self, identifier, cell, phase, operation, identity=None, extra=None):
        return self.complete(self.invoke(identifier, cell, phase, operation, identity, extra))


class Load:
    """Open-loop arrivals: arrival i is offered at start + i / rate, never later.

    A saturated worker pool records `reject` for the arrival rather than
    delaying it, so the offered rate cannot drift with service time.
    """

    def __init__(self, operations, rate, workers=64, clock=time.monotonic_ns, sleep=time.sleep):
        require(rate > 0 and workers > 0, 'invalid load generator bounds')
        self.operations, self.rate, self.workers = operations, rate, workers
        self.clock, self.sleep = clock, sleep

    def wait_until(self, deadline):
        while True:
            remaining = deadline - self.clock()
            if remaining <= 0:
                return
            self.sleep(remaining / 1e9)

    def run(self, trace, seconds):
        ledger = self.operations.ledger
        slots = threading.BoundedSemaphore(self.workers)

        def complete(invocation):
            try:
                self.operations.complete(invocation)
            finally:
                slots.release()

        start = ledger.append('window', edge='start')['monotonic_ns']
        futures = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=self.workers) as pool:
            for index, (cell, operation) in enumerate(trace):
                self.wait_until(start + int(index * 1e9 / self.rate))
                identity = new_identity() if operation == 'write' else None
                fields = {'id': f'load-{index}', 'cell': cell, 'phase': 'load', 'operation': operation,
                          'index': index, **Operations.fields(operation, identity)}
                if not slots.acquire(blocking=False):
                    ledger.append('reject', **fields)
                    continue
                futures.append(pool.submit(complete, ledger.append('invoke', **fields)))
            for future in futures:
                future.result()
        self.wait_until(start + int(seconds * 1e9))
        return ledger.append('window', edge='stop')


class Restored:
    """Restored-phase receipts, old-token probes, fresh writes and strong reads."""

    def __init__(self, operations, cells):
        self.operations, self.cells = operations, cells

    def replays(self):
        for cell in self.cells:
            latest = self.operations.latest.get(cell)
            if latest is not None:
                _, original, identity, _ = latest
                self.operations.call(f'replay-{cell}', cell, 'restored', 'replay', identity, {'of': original})

    def old_tokens(self, probe):
        """`probe(cell, token)` returns whether the restored history accepted it."""
        rows = []
        for cell in self.cells:
            latest = self.operations.latest.get(cell)
            if latest is not None:
                accepted = probe(cell, latest[3])
                require(type(accepted) is bool, 'old-token probe has no definite outcome')
                rows.append({'cell': cell, 'token': latest[3], 'accepted': accepted})
        return rows

    def fresh(self):
        for cell in self.cells:
            self.operations.call(f'fresh-{cell}', cell, 'restored', 'write', new_identity())

    def reads(self):
        for cell in self.cells:
            self.operations.call(f'read-{cell}', cell, 'restored', 'read')


class Evidence:
    """The scenario's evidence record, saved after every recorded stage."""

    def __init__(self, directory, cohort, scenario, executable, platform):
        self.path = Path(directory) / 'evidence.json'
        self.record = {'format': 1, 'platform': platform, 'scenario': scenario['name'],
                       'namespace': scenario['namespace'],
                       'publication': scenario['publication'], 'image_mode': cohort['image_mode'],
                       'owner': scenario['owner'], 'network': scenario['subnet'], 'executable_sha256': executable,
                       'groups': None, 'transition': None, 'archive': None, 'authority': [], 'restore': None,
                       'resources': {}, 'stops': [], 'errors': []}

    def save(self, witness=None):
        if witness is not None:
            self.record['authority'] = list(witness.events)
        save(self.path, self.record)
