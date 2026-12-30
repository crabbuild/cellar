#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Closed-loop public-binding load; run inside the separately capped client."""
import argparse
import collections
import concurrent.futures
import hashlib
import http.client
import json
import math
from pathlib import Path
import re
import threading
import time

DEFAULT_ENTITIES = 24
MAX_ENTITIES = 1024
BATCH = 8
# Setup and settlement probes fan out over this many connections per host set.
PROBE_WORKERS = 8
FAMILIES = ('sql', 'kv', 'queue', 'cell', 'fs', 'blob', 'fetch', 'workflow')
# Bounded attempts for idempotent, unmeasured setup of each entity.
SETUP_ATTEMPTS = 4
# Bounded attempts for one read-only verification probe.
PROBE_ATTEMPTS = 3
# Retained probe failure evidence per window; the count stays exact.
MAX_RETAINED_PROBE_RETRIES = 256
# Durable alarms fire this long after their arm request commits.
ALARM_DELAY_MS = 500
# Pending-alarm samples retained per cell: the first, then each change of its
# installed counters and a heartbeat at most this far apart. Counts stay exact.
MAX_PENDING_SAMPLES = 32
# Closed-loop clients in one window.
MAX_CONCURRENCY = 64
PENDING_HEARTBEAT_MS = 5000
# Bound for every group on all three voters to quiesce after a window.
CONVERGENCE_SECONDS = 60
# Retained history violations per window; the count stays exact.
MAX_RETAINED_VIOLATIONS = 64


def require(condition, message):
    if not condition:
        raise ValueError(message)


class Refused(Exception):
    """The application proved this attempt cannot commit."""


def refusal(status, body):
    """Only the application's typed pre-entry proof is a definite refusal."""
    if status != 503:
        return False
    try:
        reply = json.loads(body)
    except ValueError:
        return False
    return isinstance(reply, dict) and reply.get('outcome') == 'refused'


def backoff(tries):
    """Bounded exponential spacing between retries of one refused write."""
    return min(.002 * 2 ** min(tries - 1, 5), .064)


class Client:
    def __init__(self, hosts, token):
        self.connections = [http.client.HTTPConnection(host, timeout=7) for host in hosts]
        self.token = token

    def close(self):
        for connection in self.connections:
            connection.close()

    def request(self, node, operation, value):
        connection = self.connections[node % len(self.connections)]
        body = json.dumps(value, separators=(',', ':')).encode()
        try:
            connection.request('POST', '/' + operation, body,
                               {'authorization': 'Bearer ' + self.token, 'content-type': 'application/json'})
            response = connection.getresponse()
            body = response.read(64 * 1024 * 1024 + 1)
        except (OSError, http.client.HTTPException):
            # A failed exchange leaves the connection mid-request. Close it so the
            # next request reconnects instead of raising CannotSendRequest. The
            # failure still propagates; callers decide whether a retry is safe.
            connection.close()
            raise
        require(len(body) <= 64 * 1024 * 1024, 'response observer bound exceeded')
        detail = f'HTTP {response.status}: {body[:2048].decode(errors="replace")}'
        if refusal(response.status, body):
            raise Refused(detail)
        if response.status != 200:
            raise Unconfirmed(detail, ambiguous_command(response.status, body))
        return json.loads(body)


class Unconfirmed(ValueError):
    """A failed reply, with the ambiguous binding call's identity if it names one."""

    def __init__(self, detail, command=None):
        super().__init__(detail)
        self.command = command


def ambiguous_command(status, body):
    """The application's record of an ambiguous call's command identity."""
    if status != 503:
        return None
    try:
        reply = json.loads(body)
    except ValueError:
        return None
    command = reply.get('command') if isinstance(reply, dict) else None
    return command if isinstance(command, dict) else None


def value_for(identity):
    digest = hashlib.sha256(identity.encode()).hexdigest()
    return digest * 4  # Exactly 256 ASCII payload bytes in every durability mode.


def matching(writes, entity, key, digest):
    """Identities among unacknowledged writes whose value a readback observed."""
    return [item['identity'] for item in writes
            if item['entity'] == entity and item['key'] == key and item['value_sha256'] == digest]


def sha256_text(value):
    return hashlib.sha256(value.encode()).hexdigest() if isinstance(value, str) else None


def convergence_round(observations):
    """Judge one round of the three voters' `/convergence` replies.

    Returns `(settled, divergent)`. A group settles when every voter reports
    the same term and leader, has applied and persisted exactly its committed
    index, and all three applied the same position. No proposal can then still
    commit, so the selected manifests must match: equal positions and roots,
    membership and cell counts. Each voter verified its replayed images against
    that root when it applied them; a mismatch is divergence, not lag.
    """
    require(isinstance(observations, list) and len(observations) == 3
            and sorted(item.get('node') for item in observations) == [1, 2, 3], 'three voter observations required')
    counts = {len(item.get('groups') or []) for item in observations}
    require(len(counts) == 1 and counts != {0}, 'voters disagree on the group inventory')
    settled, divergent = True, []
    for ordinal in range(counts.pop()):
        replicas = [item['groups'][ordinal] for item in sorted(observations, key=lambda item: item['node'])]
        leaders = {replica['leader'] for replica in replicas}
        terms = {replica['term'] for replica in replicas}
        applied = {(replica['applied']['index'], replica['applied']['term']) for replica in replicas}
        if len(terms) != 1 or len(leaders) != 1 or None in leaders or len(applied) != 1 or any(
                replica['applied']['index'] != replica['committed'] or replica['persisted'] != replica['committed']
                for replica in replicas):
            settled = False
            continue
        selected = {(replica['manifest_position']['index'], replica['manifest_position']['term'],
                     replica['manifest_root'], replica['cells'], replica['membership_revision'])
                    for replica in replicas}
        if len(selected) != 1:
            divergent.append({'group': ordinal, 'replicas': replicas})
    return settled, divergent


def await_convergence(admin, token, seconds=CONVERGENCE_SECONDS):
    """Poll every voter until all groups quiesce, then require equal manifests.

    Divergence fails at once. An unreachable voter or a group that never
    quiesces within the bound fails too, with the last observations kept.
    """
    evidence = {'rounds': 0, 'settled': False, 'divergent': [], 'observations': None, 'errors': 0}
    deadline = time.monotonic() + seconds
    started = time.monotonic()
    while True:
        evidence['rounds'] += 1
        observations, failed = [], None
        for host in admin:
            connection = http.client.HTTPConnection(host, timeout=7)
            try:
                connection.request('GET', '/convergence', headers={'authorization': 'Bearer ' + token})
                response = connection.getresponse()
                body = response.read(4 * 1024 * 1024 + 1)
                require(response.status == 200 and len(body) <= 4 * 1024 * 1024,
                        f'convergence HTTP {response.status}: {body[:512].decode(errors="replace")}')
                observations.append(json.loads(body))
            except Exception as error:
                failed = str(error)[:512]
            finally:
                connection.close()
        if failed is None:
            evidence['observations'] = observations
            settled, divergent = convergence_round(observations)
            if divergent:
                evidence['divergent'] = divergent
                raise ConvergenceError('replica divergence: ' + json.dumps(divergent, sort_keys=True)[:4096], evidence)
            if settled:
                evidence.update(settled=True, seconds=time.monotonic() - started)
                return evidence
        else:
            evidence['errors'] += 1
            evidence['last_error'] = failed
        if time.monotonic() >= deadline:
            raise ConvergenceError('replicas did not quiesce within the convergence bound', evidence)
        time.sleep(.25)


class ConvergenceError(ValueError):
    def __init__(self, message, evidence):
        super().__init__(message)
        self.evidence = evidence


def resolution(unconfirmed_sha256, acknowledged_sha256, observed_sha256):
    """Classify one unconfirmed write from a read after every group quiesced.

    The write was its worker's last to that key and carries a value no other
    write uses, so only it or the key's prior acknowledged value can remain.
    """
    if observed_sha256 == unconfirmed_sha256:
        return 'committed'
    if observed_sha256 == acknowledged_sha256:
        return 'not_committed'
    return 'unresolved'


def history_violations(operations, resolutions):
    """Lamport's atomicity conditions for every single-writer register.

    `operations` are completed reads and writes, each with its register
    (`entity`, `key`), worker, and monotonic `start_ns`/`end_ns` from one
    client clock. A write's value is `value_for(identity)`; a read keeps the
    sha256 it observed, `None` for absent. A write's `outcome` is `ok`,
    `refused` (still refused when the window ended) or `unconfirmed`; an
    unconfirmed write has no end, and its `resolutions` entry decides whether
    it took effect. With unique values and
    one writer per register, a history is linearizable exactly when no read
    returns a value never written or resolved uncommitted, no read precedes
    its value's write, no read starts after the next write completed, and no
    read observes an older write than one that completed before it began.
    """
    registers = collections.defaultdict(lambda: ([], []))
    for operation in operations:
        registers[operation['entity'], operation['key']][operation['op'] == 'read'].append(operation)
    violations = []

    def violate(register, kind, **evidence):
        violations.append(dict(entity=register[0], key=register[1], kind=kind, **evidence))

    for register, (writes, reads) in sorted(registers.items()):
        if len({write['worker'] for write in writes}) > 1:
            violate(register, 'multiple writers')
            continue
        effective, index = [], {None: 0}
        for write in sorted(writes, key=lambda write: write['start_ns']):
            digest = sha256_text(value_for(write['identity']))
            # A write still refused at the window's end proved it cannot commit.
            outcome = {'ok': 'ok', 'refused': 'not_committed'}.get(
                write['outcome'], resolutions.get(write['identity'], 'unresolved'))
            if outcome == 'unresolved':
                violate(register, 'unresolved write', identity=write['identity'])
            elif outcome in ('ok', 'committed'):
                if effective and (effective[-1]['end_ns'] is None or write['start_ns'] < effective[-1]['end_ns']):
                    violate(register, 'overlapping writes', identity=write['identity'])
                effective.append(write)
                index[digest] = len(effective)
        observed = []
        for read in reads:
            rank = index.get(read['observed_sha256'])
            if rank is None:
                violate(register, 'value never written', observed_sha256=read['observed_sha256'],
                        start_ns=read['start_ns'], end_ns=read['end_ns'])
                continue
            if rank and read['end_ns'] < effective[rank - 1]['start_ns']:
                violate(register, 'future read', identity=effective[rank - 1]['identity'],
                        start_ns=read['start_ns'], end_ns=read['end_ns'])
            if rank < len(effective) and effective[rank]['end_ns'] is not None \
                    and effective[rank]['end_ns'] < read['start_ns']:
                violate(register, 'stale read', overwritten_by=effective[rank]['identity'],
                        observed_rank=rank, start_ns=read['start_ns'], end_ns=read['end_ns'])
            observed.append((read, rank))
        # Sweep reads by start, tracking the newest value among reads that
        # completed strictly earlier: a lower rank is a new-old inversion.
        by_end = sorted(observed, key=lambda item: item[0]['end_ns'])
        newest, finished = None, 0
        for read, rank in sorted(observed, key=lambda item: item[0]['start_ns']):
            while finished < len(by_end) and by_end[finished][0]['end_ns'] < read['start_ns']:
                if newest is None or by_end[finished][1] > newest[1]:
                    newest = by_end[finished]
                finished += 1
            if newest is not None and rank < newest[1]:
                violate(register, 'new-old inversion', observed_rank=rank, earlier_rank=newest[1],
                        start_ns=read['start_ns'], earlier_end_ns=newest[0]['end_ns'])
    return violations


def latency_summary(micros):
    values = sorted(micros)
    def percentile(p):
        return values[math.ceil(len(values) * p) - 1] / 1000 if values else None
    return {'p50_ms': percentile(.5), 'p95_ms': percentile(.95), 'p99_ms': percentile(.99),
            'max_ms': values[-1] / 1000 if values else None}


def parallel(hosts, token, items, call, record=None):
    """Run independent probes on bounded connections.

    Every probe runs. Successful observations are recorded in item order, so a
    failed probe never discards another's evidence; the first failure in item
    order is then raised.
    """
    local = threading.local()
    clients = []
    lock = threading.Lock()

    def run(item):
        client = getattr(local, 'client', None)
        if client is None:
            client = local.client = Client(hosts, token)
            with lock:
                clients.append(client)
        return call(client, item)
    items = list(items)
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=PROBE_WORKERS) as executor:
            futures = [executor.submit(run, item) for item in items]
            concurrent.futures.wait(futures)
    finally:
        for client in clients:
            client.close()
    results, failure = [], None
    for item, future in zip(items, futures):
        error = future.exception()
        if error is not None:
            failure = failure or error
            continue
        results.append(future.result())
        if record is not None:
            record(item, results[-1])
    if failure is not None:
        raise failure
    return results


def write_samples(admin, token):
    def sample(host):
        connection = http.client.HTTPConnection(host, timeout=7)
        try:
            started_ns = time.monotonic_ns()
            connection.request('GET', '/state', headers={'authorization': 'Bearer ' + token})
            response = connection.getresponse()
            body = response.read(4 * 1024 * 1024 + 1)
            require(response.status == 200 and len(body) <= 4 * 1024 * 1024,
                    f'write metrics HTTP {response.status}')
            finished_ns = time.monotonic_ns()
            state = json.loads(body)
            return {'node': state['node'], 'started_ns': started_ns, 'finished_ns': finished_ns,
                    'sample': {name: state[name] for name in ('resources', 'performance')},
                    'retained_entries': [group['retained_entries'] for group in state['groups']]}
        finally:
            connection.close()
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(admin)) as executor:
        return list(executor.map(sample, admin))


def window(hosts, token, family, entities, prefix, phase, concurrency, seconds, admin=None,
           metrics=False):
    barrier = threading.Barrier(concurrency + 1)
    deadline = [0.0]
    def worker(worker_id):
        client = Client(hosts, token)
        attempts, successful, failures, expected, batches = [], [], [], {}, {}
        refusals, refused = [], []
        sequence = 0
        barrier.wait()
        try:
            while time.monotonic() < deadline[0]:
                sequence += 1
                entity = ((sequence - 1) * concurrency + worker_id) % entities
                identity = f'{prefix}.{worker_id}.{sequence}'
                value = value_for(identity)
                key = f'{prefix}.{worker_id}'
                request = {'entity': entity, 'key': key, 'value': value}
                if family == 'queue':
                    messages = [{'id': f'{identity}.{item}', 'value': value} for item in range(BATCH)]
                    request['messages'] = messages
                    batches[identity] = messages
                if phase == 'read':
                    request['key'] = 'readseed'
                # Latency runs from the first try, so refused tries and their
                # backoff remain part of the logical request they delayed.
                entered = tried = time.monotonic_ns()
                tries, outcome = 0, None
                while outcome is None:
                    try:
                        reply = client.request(worker_id + sequence, 'read' if phase == 'read' else 'write', request)
                        if phase == 'read':
                            require(reply == value_for('readseed'), f'{family} read returned an unexpected value')
                        else:
                            require(reply is True, 'mutation result was not acknowledged')
                        outcome = 'acknowledged'
                    except Exception as error:
                        finished = time.monotonic_ns()
                        if isinstance(error, Refused) and phase != 'read':
                            # The refused try cannot commit, so the same write may
                            # be sent again to the same ingress until the window ends.
                            refusals.append((finished - tried) // 1000)
                            tries += 1
                            if time.monotonic() < deadline[0]:
                                time.sleep(backoff(tries))
                                tried = time.monotonic_ns()
                                continue
                            outcome = 'refused'
                            batches.pop(identity, None)
                            refused.append({'worker': worker_id, 'sequence': sequence, 'entity': entity, 'key': key,
                                            'identity': identity,
                                            'value_sha256': hashlib.sha256(value.encode()).hexdigest(),
                                            'tries': tries, 'error': str(error)})
                        else:
                            outcome = 'failed'
                            failures.append({'worker': worker_id, 'sequence': sequence, 'entity': entity,
                                             'ingress_node': (worker_id + sequence) % len(hosts) + 1,
                                             'finished_unix_ms': time.time_ns() // 1_000_000,
                                             'finished_window_us': (finished - started_ns) // 1000,
                                             'identity': identity, 'error': str(error),
                                             'mutation_outcome': 'unconfirmed' if phase != 'read' else 'read_failed',
                                             **({} if phase == 'read' else {'command': getattr(error, 'command', None)})})
                            attempts.append((finished - entered) // 1000)
                if outcome != 'acknowledged':
                    break  # Never replace an unknown mutation with a fresh-ID retry.
                elapsed = (time.monotonic_ns() - entered) // 1000
                successful.append(elapsed)
                if family == 'queue':
                    for message in messages:
                        expected[message['id']] = hashlib.sha256(message['value'].encode()).hexdigest()
                elif phase != 'read':
                    expected[(entity, key)] = (identity, value)
                attempts.append(elapsed)
        finally:
            client.close()
        return attempts, successful, failures, expected, batches, refusals, refused
    measurement = {'before': write_samples(admin, token)} if metrics else None
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as executor:
        futures = [executor.submit(worker, i) for i in range(concurrency)]
        start = time.monotonic()
        started_ns = round(start * 1_000_000_000)
        deadline[0] = start + seconds
        barrier.wait()
        results = [future.result() for future in futures]
    elapsed = time.monotonic() - start
    attempts = [latency for result in results for latency in result[0]]
    successful = [latency for result in results for latency in result[1]]
    errors = [error for result in results for error in result[2]]
    expected = {key: value for result in results for key, value in result[3].items()}
    batches = {key: value for result in results for key, value in result[4].items()}
    refusals = [latency for result in results for latency in result[5]]
    refused = [write for result in results for write in result[6]]
    # A write still refused when the window ended is neither an attempt nor
    # unconfirmed: no SQL worker received it, or its preparation was sealed.
    # Each refused try keeps its latency.
    row = {'phase': phase, 'prefix': prefix, 'concurrency': concurrency, 'requested_seconds': seconds,
           'elapsed_seconds': elapsed, 'attempts': len(attempts), 'successful_requests': len(successful),
           'errors': errors, 'requests_per_second': len(successful) / elapsed,
           'attempt_latency_us': attempts, 'success_latency_us': successful,
           'attempt_latency': latency_summary(attempts), 'success_latency': latency_summary(successful),
           'refusals': len(refusals), 'refusal_latency_us': refusals, 'refusal_latency': latency_summary(refusals),
           'refused_writes': refused, 'verified': False}
    if family == 'queue':
        # Record the producer ledger before any verification I/O can fail.
        row.update(acknowledged_messages=len(expected), acknowledged_message_hashes=expected,
                   attempted_batches=batches, delivery_observations={}, delivery_probe_round=0,
                   delivery_probe_complete=False, delivery_set_verified=False,
                   queue_metric_observations={}, queue_metrics_probe_round=0,
                   queue_metrics_probe_complete=False, queue_settlement_verified=False)
    elif phase != 'read':
        row.update(producer_workers=[{'worker': worker, 'attempts': len(result[0]),
                                      'acknowledged': len(result[1]), 'refused': len(result[6])}
                                     for worker, result in enumerate(results)],
                   acknowledged_writes=[{'entity': entity, 'key': key, 'identity': identity,
                                         'value_sha256': hashlib.sha256(value.encode()).hexdigest()}
                                        for (entity, key), (identity, value) in expected.items()],
                   unconfirmed_writes=[{'entity': error['entity'], 'key': f"{prefix}.{error['worker']}",
                                        'identity': error['identity'],
                                        'value_sha256': hashlib.sha256(value_for(error['identity']).encode()).hexdigest(),
                                        'command': error['command']}
                                       for error in errors],
                   readback_observations=[], readback_probe_pending=None, readback_probe_complete=False)
    client = None

    def converge():
        row['convergence'] = None
        try:
            row['convergence'] = await_convergence(admin, token)
        except ConvergenceError as error:
            row['convergence'] = error.evidence
            raise
    if measurement is not None:
        row['write_metrics'] = measurement
        try:
            measurement['after'] = write_samples(admin, token)
        except Exception as error:
            row['write_metrics_error'] = str(error)[:512]
    try:
        if admin and phase != 'read' and family != 'queue':
            # Readback and resolution follow quiescence; no proposal can still commit.
            converge()
        client = Client(hosts, token)
        if family == 'queue':
            drain_deadline = time.monotonic() + 60
            observed = {}
            while True:
                row['delivery_probe_round'] += 1
                row['delivery_probe_complete'] = False
                observed = {}
                duplicates = 0
                for node in range(3):
                    deliveries = client.request(node, 'deliveries', {'prefix': prefix + '.'})
                    row['delivery_observations'][str(node)] = {
                        'round': row['delivery_probe_round'], 'messages': deliveries}
                    for identity, (body, count) in deliveries.items():
                        require(identity not in observed or observed[identity] == body, 'cross-node Queue body mismatch')
                        duplicates += count - int(identity not in observed)
                        observed[identity] = body
                row['delivery_probe_complete'] = True
                if set(expected) <= set(observed) or time.monotonic() >= drain_deadline:
                    break
                time.sleep(.2)
            def read_metrics():
                row['queue_metrics_probe_round'] += 1
                row['queue_metrics_probe_complete'] = False
                def observe(entity, metric):
                    row['queue_metric_observations'][str(entity)] = {
                        'round': row['queue_metrics_probe_round'], 'metrics': metric}
                metrics = parallel(hosts, token, range(entities),
                                   lambda probe, entity: probe.request(entity % 3, 'metrics', {'entity': entity}),
                                   observe)
                row['queue_metrics_probe_complete'] = True
                return metrics
            metrics = read_metrics()
            # Delivery is observed before its ack commits. Wait for actual durable
            # settlement as well as callback observation, under a bounded drain.
            while any(metric['backlog'] != 0 for metric in metrics) and time.monotonic() < drain_deadline:
                time.sleep(.2)
                metrics = read_metrics()
            drained = time.monotonic() - start
            row.update(delivered_messages=len(observed),
                       duplicate_deliveries=duplicates, missing_messages=sorted(set(expected) - set(observed)),
                       extra_messages=sorted(set(observed) - set(expected)), queue_metrics=metrics,
                       enqueue_messages_per_second=len(expected) / elapsed, enqueue_and_drain_seconds=drained,
                       verified_messages_per_second_including_drain=len(expected) / drained)
            require(observed == expected, 'Queue delivery set/body differs from acknowledged messages')
            row['delivery_set_verified'] = True
            require(all(metric['backlog'] == 0 and metric['dead'] == 0 for metric in metrics), 'Queue backlog or dead-letter messages remain')
            row['queue_settlement_verified'] = True
            if admin:
                # Delivery appends acknowledgements until settlement; compare after it.
                converge()
        elif phase != 'read':
            # Every acknowledged key must show its latest acknowledgement, which
            # also excludes a later refused write. A key whose only write was
            # refused must still be absent.
            probes = [(entity, key, identity, value) for (entity, key), (identity, value) in expected.items()]
            probes += [(item['entity'], item['key'], None, None) for item in refused
                       if (item['entity'], item['key']) not in expected]
            for index, (entity, key, identity, value) in enumerate(probes):
                row['readback_probe_pending'] = {'entity': entity, 'key': key,
                                                'expected_identity': identity}
                observed = client.request(index + 1, 'read', {'entity': entity, 'key': key})
                observed_hash = hashlib.sha256(observed.encode()).hexdigest() if isinstance(observed, str) else None
                observation = {'entity': entity, 'key': key, 'expected_identity': identity,
                               'expected_sha256': None if value is None else hashlib.sha256(value.encode()).hexdigest(),
                               'observed_type': type(observed).__name__, 'observed_sha256': observed_hash,
                               'matching_unconfirmed_identities': matching(row['unconfirmed_writes'], entity, key, observed_hash),
                               'matching_refused_identities': matching(refused, entity, key, observed_hash)}
                row['readback_observations'].append(observation)
                row['readback_probe_pending'] = None
                row['readback_probe_complete'] = index + 1 == len(probes)
                require(observed == value, 'write readback mismatch: ' + json.dumps(observation, sort_keys=True))
            row['verified_keys'] = len(expected)
            row['readback_probe_complete'] = True
        require(not errors, 'request failures retained; this window is not qualified')
        require(len(successful) > 0 and elapsed >= seconds, 'incomplete offered measurement interval')
        row['verified'] = True
    except Exception as error:
        row['verification_error'] = str(error)
    finally:
        if client is not None:
            client.close()
    if family != 'queue' and phase != 'read' and row['unconfirmed_writes'] \
            and (row.get('convergence') or {}).get('settled'):
        resolve_writes(hosts, token, row, expected, refused)
    return row


def probe_read(client, entity, key):
    """One read-only probe; a lost or refused reply may be reissued."""
    for attempt in range(1, PROBE_ATTEMPTS + 1):
        try:
            return client.request(entity, 'read', {'entity': entity, 'key': key})
        except Exception:
            if attempt == PROBE_ATTEMPTS:
                raise
            time.sleep(.2 * attempt)


def resolve_writes(hosts, token, row, expected, refused):
    """Resolve each unconfirmed write after quiescence, then check every key.

    This probes all keys the window wrote, independently of the readback that
    stops at its first mismatch, so one committed unconfirmed write cannot hide
    another key's loss. It never retries or replays a write. The window itself
    stays unqualified: its request failures remain.
    """
    acknowledged = {register: sha256_text(value) for register, (_, value) in expected.items()}
    pending = {(item['entity'], item['key']): item for item in row['unconfirmed_writes']}
    registers = sorted(set(acknowledged) | set(pending) | {(item['entity'], item['key']) for item in refused})
    observed = {}
    row.update(ambiguity_resolution=[], resolved_history_mismatches=[], resolved_history_verified=False)
    try:
        parallel(hosts, token, registers, lambda client, register: probe_read(client, *register),
                 lambda register, value: observed.__setitem__(register, sha256_text(value)))
    except Exception as error:
        row['resolution_error'] = str(error)[:512]
        return
    for register in registers:
        item = pending.get(register)
        if item is not None:
            outcome = resolution(item['value_sha256'], acknowledged.get(register), observed[register])
            row['ambiguity_resolution'].append({'identity': item['identity'], 'command': item['command'],
                                                'entity': register[0], 'key': register[1], 'resolution': outcome,
                                                'observed_sha256': observed[register]})
            if outcome != 'unresolved':
                continue
        elif observed[register] == acknowledged.get(register):
            continue
        row['resolved_history_mismatches'].append({'entity': register[0], 'key': register[1],
                                                   'expected_sha256': acknowledged.get(register),
                                                   'observed_sha256': observed[register]})
    row['resolved_history_verified'] = not row['resolved_history_mismatches']


def history_window(hosts, token, family, entities, prefix, concurrency, seconds, admin=None):
    """Concurrent reads and writes on single-writer registers, checked for
    linearizability against every operation's client invocation and completion.

    Worker `w` alone writes register `prefix.w` on entity `w % entities`, with a
    unique value per write, and alternately reads the next worker's register,
    or its own when it is alone. A refused write is resent with its identity as
    in a write window; any other write failure stops the worker, and the write
    stays in the history without an end until quiescence resolves it.
    """
    barrier = threading.Barrier(concurrency + 1)
    deadline = [0.0]

    def worker(worker_id):
        client = Client(hosts, token)
        operations, successful, failures, refused, refusals = [], [], [], [], []
        own = (worker_id % entities, f'{prefix}.{worker_id}')
        sequence = reads = 0
        barrier.wait()
        try:
            while time.monotonic() < deadline[0]:
                writing = (sequence + reads) % 2 == 0
                if writing:
                    sequence += 1
                    entity, key = own
                    identity = f'{prefix}.{worker_id}.{sequence}'
                    request, operation = {'entity': entity, 'key': key, 'value': value_for(identity)}, 'write'
                else:
                    reads += 1
                    target = (worker_id + 1) % concurrency
                    entity, key = target % entities, f'{prefix}.{target}'
                    request, operation = {'entity': entity, 'key': key}, 'read'
                entered = tried = time.monotonic_ns()
                tries, outcome, reply = 0, None, None
                while outcome is None:
                    try:
                        reply = client.request(worker_id + sequence + reads, operation, request)
                        require(not writing or reply is True, 'mutation result was not acknowledged')
                        outcome = 'ok'
                    except Exception as error:
                        finished = time.monotonic_ns()
                        if isinstance(error, Refused) and writing:
                            refusals.append((finished - tried) // 1000)
                            tries += 1
                            if time.monotonic() < deadline[0]:
                                time.sleep(backoff(tries))
                                tried = time.monotonic_ns()
                                continue
                            outcome = 'refused'
                            refused.append({'worker': worker_id, 'sequence': sequence, 'entity': entity, 'key': key,
                                            'identity': identity, 'value_sha256': sha256_text(request['value']),
                                            'tries': tries, 'error': str(error)})
                            operations.append({'op': 'write', 'worker': worker_id, 'entity': entity, 'key': key,
                                               'identity': identity, 'outcome': 'refused',
                                               'start_ns': tried - started_ns, 'end_ns': finished - started_ns})
                        else:
                            outcome = 'failed'
                            failures.append({'worker': worker_id, 'sequence': sequence, 'entity': entity, 'key': key,
                                             'identity': identity if writing else None, 'error': str(error),
                                             'command': getattr(error, 'command', None),
                                             'mutation_outcome': 'unconfirmed' if writing else 'read_failed'})
                            if writing:
                                operations.append({'op': 'write', 'worker': worker_id, 'entity': entity, 'key': key,
                                                   'identity': identity, 'outcome': 'unconfirmed',
                                                   'start_ns': tried - started_ns, 'end_ns': None})
                if outcome != 'ok':
                    break
                finished = time.monotonic_ns()
                successful.append((finished - entered) // 1000)
                record = {'op': operation, 'worker': worker_id, 'entity': entity, 'key': key,
                          'start_ns': tried - started_ns, 'end_ns': finished - started_ns}
                if writing:
                    record.update(identity=identity, outcome='ok')
                else:
                    record['observed_sha256'] = sha256_text(reply)
                operations.append(record)
        finally:
            client.close()
        return operations, successful, failures, refused, refusals
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as executor:
        futures = [executor.submit(worker, i) for i in range(concurrency)]
        start = time.monotonic()
        started_ns = time.monotonic_ns()
        deadline[0] = start + seconds
        barrier.wait()
        results = [future.result() for future in futures]
    elapsed = time.monotonic() - start
    operations = sorted((operation for result in results for operation in result[0]),
                        key=lambda operation: (operation['start_ns'], operation['worker']))
    successful = [latency for result in results for latency in result[1]]
    errors = [error for result in results for error in result[2]]
    refused = [item for result in results for item in result[3]]
    refusals = [latency for result in results for latency in result[4]]
    row = {'phase': 'history', 'prefix': prefix, 'concurrency': concurrency, 'requested_seconds': seconds,
           'elapsed_seconds': elapsed, 'attempts': len(successful) + len(errors), 'successful_requests': len(successful),
           'errors': errors, 'requests_per_second': len(successful) / elapsed,
           'success_latency_us': successful, 'success_latency': latency_summary(successful),
           'refusals': len(refusals), 'refusal_latency_us': refusals, 'refusal_latency': latency_summary(refusals),
           'refused_writes': refused, 'operations': operations, 'convergence': None,
           'ambiguity_resolution': [], 'history_violations': [], 'history_violation_count': None,
           'history_verified': False, 'verified': False}
    try:
        if admin:
            try:
                row['convergence'] = await_convergence(admin, token)
            except ConvergenceError as error:
                row['convergence'] = error.evidence
                raise
            resolve_history(hosts, token, row, operations, [
                operation for operation in operations
                if operation['op'] == 'write' and operation['outcome'] == 'unconfirmed'])
        resolutions = {item['identity']: item['resolution'] for item in row['ambiguity_resolution']}
        violations = history_violations(operations, resolutions)
        row['history_violation_count'] = len(violations)
        row['history_violations'] = violations[:MAX_RETAINED_VIOLATIONS]
        require(not violations, 'history is not linearizable: ' + json.dumps(violations[:4], sort_keys=True))
        row['history_verified'] = True
        require(not errors, 'request failures retained; this window is not qualified')
        require(len(successful) > 0 and elapsed >= seconds, 'incomplete offered measurement interval')
        row['verified'] = True
    except Exception as error:
        row['verification_error'] = str(error)
    return row


def resolve_history(hosts, token, row, operations, unconfirmed):
    """Resolve each history's unconfirmed final write by one quiesced read."""
    if not unconfirmed:
        return
    last = {}
    for operation in operations:
        if operation['op'] == 'write' and operation['outcome'] == 'ok':
            last[operation['entity'], operation['key']] = sha256_text(value_for(operation['identity']))
    registers = [(operation['entity'], operation['key']) for operation in unconfirmed]
    observed = {}
    parallel(hosts, token, registers, lambda client, register: probe_read(client, *register),
             lambda register, value: observed.__setitem__(register, sha256_text(value)))
    for operation, register in zip(unconfirmed, registers):
        outcome = resolution(sha256_text(value_for(operation['identity'])), last.get(register), observed[register])
        command = next((error['command'] for error in row['errors'] if error['identity'] == operation['identity']), None)
        row['ambiguity_resolution'].append({'identity': operation['identity'], 'command': command,
                                            'entity': register[0], 'key': register[1], 'resolution': outcome,
                                            'observed_sha256': observed[register]})


def retain_pending(trace, sample):
    """Keep the first sample, counter changes and heartbeats, within the bound."""
    trace['count'] += 1
    samples = trace['samples']
    if samples and samples[-1]['alarm'] == sample['alarm'] \
            and sample['offset_ms'] - samples[-1]['offset_ms'] < PENDING_HEARTBEAT_MS:
        return
    if len(samples) == MAX_PENDING_SAMPLES:
        del samples[1]
    samples.append(sample)


def firing_of(value, label):
    """The cell's own record of one label's firing, if the reply carries it."""
    firings = value.get('firings') if isinstance(value, dict) else None
    firing = firings.get(label) if isinstance(firings, dict) else None
    return firing if isinstance(firing, dict) else None


def firing_lateness(armed, observed):
    """Each armed label's firing delay past its scheduled deadline, in server ms.

    Both times come from the cell's own records. They may come from different
    leaders' wall clocks, so this is evidence, not a clock-synchronized bound.
    """
    lateness = {}
    for entity, label in sorted(armed.items()):
        firing = firing_of(observed.get(entity), label)
        if firing is not None and type(firing.get('fired_ms')) is int \
                and type(firing.get('scheduled_ms')) is int:
            lateness[str(entity)] = firing['fired_ms'] - firing['scheduled_ms']
    return lateness


def retried_firings(armed, observed):
    """Firings that needed more than one claim or followed a failed firing."""
    retried = []
    for entity, label in sorted(armed.items()):
        firing = firing_of(observed.get(entity), label)
        alarm = firing.get('alarm') if firing is not None else None
        if isinstance(alarm, dict) and ((alarm.get('attempts') or 0) > 1 or (alarm.get('retry') or 0) > 0):
            retried.append({'entity': entity, 'attempts': alarm.get('attempts'),
                            'retry': alarm.get('retry'), 'counted_retry': alarm.get('counted_retry')})
    return retried


def alarm_batch(hosts, token, entities, prefix, concurrency):
    """Arm exactly one durable alarm per cell, then observe every firing once.

    Arming is closed-loop; completion is verified independently by reading each
    cell's committed firing ledger. A definitely refused arm never installed
    its alarm, so the same label is resent to the same ingress until the arming
    deadline; one still refused then is listed as refused. An unknown arm
    outcome stops its worker and keeps the window unqualified; it is never
    replaced with a fresh label. Each probe also reports the cell's next due
    time and retry counters, so a late alarm shows whether it waited out a
    backoff or a lease, or stayed due.
    """
    remaining = collections.deque(range(entities))
    lock = threading.Lock()
    barrier = threading.Barrier(concurrency + 1)
    arm_deadline = [0.0]

    def worker(worker_id):
        client = Client(hosts, token)
        attempts, successful, failures, armed = [], [], [], {}
        refusals, refused = [], []
        barrier.wait()
        try:
            while True:
                with lock:
                    if not remaining:
                        break
                    entity = remaining.popleft()
                label = f'{prefix}.{entity}'
                # Latency runs from the first try, so refused tries and their
                # backoff remain part of the arm they delayed.
                entered = tried = time.monotonic_ns()
                tries, outcome = 0, None
                while outcome is None:
                    try:
                        reply = client.request(worker_id + entity, 'arm',
                                               {'entity': entity, 'label': label, 'after_ms': ALARM_DELAY_MS})
                        require(reply is True, 'alarm arm was not acknowledged')
                        outcome = 'armed'
                    except Exception as error:
                        finished = time.monotonic_ns()
                        if isinstance(error, Refused):
                            refusals.append((finished - tried) // 1000)
                            tries += 1
                            if time.monotonic() < arm_deadline[0]:
                                time.sleep(backoff(tries))
                                tried = time.monotonic_ns()
                                continue
                            outcome = 'refused'
                            refused.append({'worker': worker_id, 'entity': entity, 'label': label,
                                            'tries': tries, 'error': str(error)})
                        else:
                            outcome = 'failed'
                            attempts.append((finished - entered) // 1000)
                            failures.append({'worker': worker_id, 'entity': entity, 'label': label,
                                             'error': str(error), 'mutation_outcome': 'unconfirmed'})
                if outcome != 'armed':
                    break
                elapsed = (time.monotonic_ns() - entered) // 1000
                successful.append(elapsed)
                attempts.append(elapsed)
                armed[entity] = label
        finally:
            client.close()
        return attempts, successful, failures, armed, refusals, refused
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as executor:
        futures = [executor.submit(worker, i) for i in range(concurrency)]
        start = time.monotonic()
        # Refused arms are resent within the bound the firing probes get.
        arm_deadline[0] = start + 60 + entities * 0.05
        barrier.wait()
        results = [future.result() for future in futures]
    armed_seconds = time.monotonic() - start
    attempts = [latency for result in results for latency in result[0]]
    successful = [latency for result in results for latency in result[1]]
    errors = [error for result in results for error in result[2]]
    armed = {entity: label for result in results for entity, label in result[3].items()}
    refusals = [latency for result in results for latency in result[4]]
    refused = [arm for result in results for arm in result[5]]
    # As in a write window, a refused try is not an attempt and keeps its latency.
    row = {'phase': 'alarm', 'prefix': prefix, 'concurrency': concurrency, 'entities': entities,
           'alarm_delay_ms': ALARM_DELAY_MS, 'attempts': len(attempts), 'successful_requests': len(successful),
           'refusals': len(refusals), 'refusal_latency_us': refusals, 'refusal_latency': latency_summary(refusals),
           'refused_arms': refused, 'errors': errors, 'elapsed_seconds': armed_seconds,
           'requests_per_second': len(successful) / armed_seconds if armed_seconds > 0 else 0.0,
           'attempt_latency_us': attempts, 'success_latency_us': successful,
           'attempt_latency': latency_summary(attempts), 'success_latency': latency_summary(successful),
           'armed_labels': {str(entity): label for entity, label in sorted(armed.items())},
           'fired_observations': {}, 'fired_probe_round': 0, 'fired_probe_complete': False,
           'pending_traces': {}, 'verified': False}
    try:
        deadline = time.monotonic() + 60 + entities * 0.05
        observed = {}
        probe_retries = row['fired_probe_retries'] = []
        row['fired_probe_retry_count'] = 0
        retry_lock = threading.Lock()

        def fired(probe, entity):
            # The probe handler only reads committed Storage, so a lost or
            # refused probe reply may be reissued; the firing oracle is unchanged.
            for attempt in range(1, PROBE_ATTEMPTS + 1):
                try:
                    value = probe.request(entity, 'fired', {'entity': entity})
                    # Client monotonic time since the first arm, beside the
                    # reply's server wall clock, places it within the batch.
                    return value, round((time.monotonic() - start) * 1000)
                except Exception as error:
                    with retry_lock:
                        row['fired_probe_retry_count'] += 1
                        if len(probe_retries) < MAX_RETAINED_PROBE_RETRIES:
                            probe_retries.append({'entity': entity, 'attempt': attempt, 'error': str(error)[:512]})
                    if attempt == PROBE_ATTEMPTS:
                        raise
                    time.sleep(0.2 * attempt)

        def polled(probe, entity):
            # Overload refusals persist while a group drains its firings. A
            # probe that exhausts its attempts leaves the cell for a later pass.
            try:
                return fired(probe, entity)
            except Exception:
                return None

        def settled(entity):
            value = observed.get(entity)
            return value is not None and not value['pending'] and value['fired'].get(armed.get(entity, '')) == 1

        def observe(entity, probe):
            if probe is None:
                return
            value, offset_ms = probe
            observed[entity] = value
            row['fired_observations'][str(entity)] = {'round': row['fired_probe_round'],
                                                      'offset_ms': offset_ms, 'value': value}
            if value['pending']:
                trace = row['pending_traces'].setdefault(str(entity), {'count': 0, 'samples': []})
                retain_pending(trace, {'round': row['fired_probe_round'], 'offset_ms': offset_ms,
                                       'now_ms': value.get('now_ms'), 'next_due_ms': value.get('next_due_ms'),
                                       'alarm': value.get('alarm')})
        # Probe unsettled cells until every armed label is observed, then confirm
        # every cell once more so a late duplicate or re-armed alarm still fails.
        while True:
            row['fired_probe_round'] += 1
            row['fired_probe_complete'] = False
            pending = [entity for entity in range(entities) if not settled(entity)]
            parallel(hosts, token, pending, polled, observe)
            if all(settled(entity) for entity in armed) or time.monotonic() >= deadline:
                break
            time.sleep(.2)
        # The confirmation round reissues refused probes until its own deadline;
        # its last pass raises a persistent probe failure.
        row['fired_probe_round'] += 1
        confirm_deadline = time.monotonic() + 60
        while True:
            unconfirmed = [entity for entity in range(entities)
                           if row['fired_observations'].get(str(entity), {}).get('round') != row['fired_probe_round']]
            if not unconfirmed:
                break
            last = time.monotonic() >= confirm_deadline
            parallel(hosts, token, unconfirmed, fired if last else polled, observe)
            if last:
                break
            time.sleep(.5)
        row['fired_probe_complete'] = True
        row['fire_complete_seconds'] = time.monotonic() - start
        row['missing_alarms'] = sorted(entity for entity, label in armed.items()
                                       if observed[entity]['fired'].get(label, 0) == 0)
        row['duplicate_alarms'] = sorted(entity for entity, value in observed.items()
                                         if any(count != 1 for count in value['fired'].values()))
        row['pending_alarms'] = sorted(entity for entity, value in observed.items() if value['pending'])
        # A still-pending alarm whose next due time has passed was not woken;
        # one with a future due time is waiting out a backoff or claim lease.
        row['pending_alarm_states'] = [
            {'entity': entity, 'now_ms': observed[entity].get('now_ms'),
             'next_due_ms': observed[entity].get('next_due_ms'),
             'scheduled_ms': observed[entity].get('scheduled_ms'), 'alarm': observed[entity].get('alarm')}
            for entity in row['pending_alarms']]
        lateness = row['fire_lateness_ms'] = firing_lateness(armed, observed)
        row['fire_lateness'] = latency_summary([ms * 1000 for ms in lateness.values()])
        row['retried_firings'] = retried_firings(armed, observed)
        require(not row['missing_alarms'] and not row['duplicate_alarms'] and not row['pending_alarms'],
                'alarm firing ledger differs from armed alarms')
        require(not errors, 'request failures retained; this window is not qualified')
        require(not refused, 'an alarm arm was still refused at the arming deadline')
        require(len(armed) == entities, 'not every cell armed its alarm')
        row['verified'] = True
    except Exception as error:
        row['verification_error'] = str(error)
    return row


WORKFLOW_TERMINAL = ('complete', 'errored', 'terminated')


def workflow_id(prefix, entity):
    """A Workflow instance id: only letters, digits, hyphens and underscores."""
    return re.sub(r'[^A-Za-z0-9_-]', '_', f'{prefix}.{entity}')


def workflow_batch(hosts, token, entities, prefix, concurrency):
    """Create one fresh Workflow instance per identity, then observe every
    acknowledged instance complete with exactly its own echoed value.

    Creation is closed-loop. A definitely refused create cannot have
    committed, so it is reissued with the same instance id until the batch's
    creation deadline. Any other failure stops its worker and keeps the batch
    unqualified; it is never replaced with a fresh id. Completion is verified
    independently from each instance's committed status. Each new instance is
    a new cell that its group admits on first use.
    """
    remaining = collections.deque(range(entities))
    lock = threading.Lock()
    barrier = threading.Barrier(concurrency + 1)
    create_deadline = [0.0]

    def worker(worker_id):
        client = Client(hosts, token)
        attempts, successful, failures, created, refusals, refused = [], [], [], {}, [], []
        barrier.wait()
        try:
            while True:
                with lock:
                    if not remaining:
                        break
                    entity = remaining.popleft()
                instance = workflow_id(prefix, entity)
                request = {'entity': entity, 'id': instance, 'value': value_for(instance)}
                entered = tried = time.monotonic_ns()
                tries, outcome = 0, None
                while outcome is None:
                    try:
                        require(client.request(worker_id + entity, 'create', request) is True,
                                'workflow create was not acknowledged')
                        outcome = 'acknowledged'
                    except Exception as error:
                        finished = time.monotonic_ns()
                        if isinstance(error, Refused) and time.monotonic() < create_deadline[0]:
                            refusals.append((finished - tried) // 1000)
                            tries += 1
                            time.sleep(backoff(tries))
                            tried = time.monotonic_ns()
                            continue
                        attempts.append((finished - entered) // 1000)
                        if isinstance(error, Refused):
                            outcome = 'refused'
                            refused.append({'worker': worker_id, 'entity': entity, 'id': instance,
                                            'tries': tries + 1, 'error': str(error)})
                        else:
                            outcome = 'failed'
                            failures.append({'worker': worker_id, 'entity': entity, 'id': instance,
                                             'error': str(error), 'mutation_outcome': 'unconfirmed'})
                if outcome != 'acknowledged':
                    break  # Never replace an unknown or refused create with a fresh id.
                elapsed = (time.monotonic_ns() - entered) // 1000
                successful.append(elapsed)
                attempts.append(elapsed)
                created[entity] = instance
        finally:
            client.close()
        return attempts, successful, failures, created, refusals, refused
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as executor:
        futures = [executor.submit(worker, i) for i in range(concurrency)]
        start = time.monotonic()
        create_deadline[0] = start + 60 + entities * 0.05
        barrier.wait()
        results = [future.result() for future in futures]
    created_seconds = time.monotonic() - start
    attempts = [latency for result in results for latency in result[0]]
    successful = [latency for result in results for latency in result[1]]
    errors = [error for result in results for error in result[2]]
    created = {entity: instance for result in results for entity, instance in result[3].items()}
    refusals = [latency for result in results for latency in result[4]]
    refused = [item for result in results for item in result[5]]
    row = {'phase': 'workflow', 'prefix': prefix, 'concurrency': concurrency, 'entities': entities,
           'attempts': len(attempts), 'successful_requests': len(successful), 'errors': errors,
           'elapsed_seconds': created_seconds,
           'requests_per_second': len(successful) / created_seconds if created_seconds > 0 else 0.0,
           'attempt_latency_us': attempts, 'success_latency_us': successful,
           'attempt_latency': latency_summary(attempts), 'success_latency': latency_summary(successful),
           'refusals': len(refusals), 'refusal_latency_us': refusals, 'refusal_latency': latency_summary(refusals),
           'refused_creates': refused,
           'created_instances': {str(entity): instance for entity, instance in sorted(created.items())},
           'status_observations': {}, 'status_probe_round': 0, 'status_probe_complete': False,
           'verified': False}
    try:
        settle_deadline = time.monotonic() + 60 + entities * 0.1
        observed = {}
        probe_retries = row['status_probe_retries'] = []
        row['status_probe_retry_count'] = 0
        retry_lock = threading.Lock()

        def status(probe, entity):
            # Status only reads committed instance state, so a lost or refused
            # probe reply may be reissued; the completion oracle is unchanged.
            for attempt in range(1, PROBE_ATTEMPTS + 1):
                try:
                    value = probe.request(entity, 'status', {'entity': entity, 'id': created[entity]})
                    return value, round((time.monotonic() - start) * 1000)
                except Exception as error:
                    with retry_lock:
                        row['status_probe_retry_count'] += 1
                        if len(probe_retries) < MAX_RETAINED_PROBE_RETRIES:
                            probe_retries.append({'entity': entity, 'attempt': attempt, 'error': str(error)[:512]})
                    if attempt == PROBE_ATTEMPTS:
                        raise
                    time.sleep(0.2 * attempt)

        def polled(probe, entity):
            try:
                return status(probe, entity)
            except Exception:
                return None

        def settled(entity):
            value = observed.get(entity)
            return isinstance(value, dict) and value.get('state') in WORKFLOW_TERMINAL

        def observe(entity, probe):
            if probe is None:
                return
            value, offset_ms = probe
            observed[entity] = value
            row['status_observations'][str(entity)] = {'round': row['status_probe_round'],
                                                       'offset_ms': offset_ms, 'value': value}
        while True:
            row['status_probe_round'] += 1
            row['status_probe_complete'] = False
            pending = [entity for entity in sorted(created) if not settled(entity)]
            parallel(hosts, token, pending, status if time.monotonic() >= settle_deadline else polled, observe)
            if all(settled(entity) for entity in created) or time.monotonic() >= settle_deadline:
                break
            time.sleep(.2)
        row['status_probe_complete'] = True
        row['complete_seconds'] = time.monotonic() - start
        outputs = {entity: (observed.get(entity) or {}).get('output') for entity in created}
        row['incomplete_instances'] = sorted(entity for entity in created if not settled(entity))
        row['failed_instances'] = sorted(entity for entity in created
                                         if settled(entity) and observed[entity]['state'] != 'complete')
        row['mismatched_outputs'] = sorted(
            entity for entity in created if settled(entity) and observed[entity]['state'] == 'complete'
            and not (isinstance(outputs[entity], dict) and outputs[entity].get('value') == value_for(created[entity])))
        # A step that ran more than once is allowed by the step contract but
        # shows a turn lost after the step's effect; record it as evidence.
        row['retried_steps'] = sorted(entity for entity in created
                                      if isinstance(outputs[entity], dict) and (outputs[entity].get('attempt') or 1) > 1)
        require(not row['incomplete_instances'] and not row['failed_instances'] and not row['mismatched_outputs'],
                'workflow outcomes differ from acknowledged creations')
        require(not errors and not refused, 'request failures or refusals retained; this batch is not qualified')
        require(len(created) == entities, 'not every identity created its instance')
        row['verified'] = True
    except Exception as error:
        row['verification_error'] = str(error)
    return row


def phases(family):
    """Each concurrency level's windows. SQL and KV end with a history window."""
    if family == 'queue':
        return ['warmup', 'enqueue']
    if family == 'workflow':
        # Seeds already completed in setup; each batch creates fresh instances.
        return ['read', 'workflow']
    return ['warmup', 'write', 'read'] + {'sql': ['history'], 'kv': ['history'], 'cell': ['alarm']}.get(family, [])


def run(args):
    require(args.family in FAMILIES, 'invalid family')
    require(not args.raft_write_metrics or (args.admin_hosts is not None and 'write' in phases(args.family)),
            'Raft write metrics require three voter endpoints and write windows')
    require(1 <= args.entities <= MAX_ENTITIES, 'invalid service population')
    require(1 <= args.seconds <= 120 and 1 <= args.repetitions <= 5 and 1 <= args.warmup <= 30, 'invalid timing')
    require(len(args.hosts) == 3 and all(1 <= c <= MAX_CONCURRENCY for c in args.concurrency), 'invalid offered topology/concurrency')
    token = Path('/config/token').read_text().strip()
    client = Client(args.hosts, token)
    try:
        for node in range(3):
            require(client.request(node, 'ready', {}) == {'family': args.family, 'entities': args.entities}, 'readiness identity mismatch')
    finally:
        client.close()
    if args.family != 'queue':
        retries = []

        def seed(probe, entity):
            # Unmeasured setup is idempotent (CREATE TABLE IF NOT EXISTS and a
            # constant upsert), so an ambiguous or refused attempt may be
            # reissued. Measured windows never retry an unknown mutation.
            for attempt in range(1, SETUP_ATTEMPTS + 1):
                try:
                    if args.family == 'sql':
                        require(probe.request(entity, 'setup', {'entity': entity}) is True, 'SQL setup failed')
                    if args.family == 'workflow':
                        # Creation skips an existing seed; its echo must complete.
                        require(probe.request(entity, 'seed', {'entity': entity,
                                                               'value': value_for('readseed')}) is True, 'workflow seed failed')
                        settle = time.monotonic() + 120
                        while probe.request(entity, 'read', {'entity': entity}) != value_for('readseed'):
                            require(time.monotonic() < settle, 'workflow seed did not complete')
                            time.sleep(0.25)
                        return
                    require(probe.request(entity, 'write', {'entity': entity, 'key': 'readseed',
                                                            'value': value_for('readseed')}) is True, 'read seed failed')
                    return
                except Exception as error:
                    retries.append({'entity': entity, 'attempt': attempt, 'error': str(error)[:512]})
                    if attempt == SETUP_ATTEMPTS:
                        raise
                    time.sleep(min(2.0, 0.25 * attempt))
        try:
            parallel(args.hosts, token, range(args.entities), seed)
        finally:
            print('PRIMITIVE_SETUP ' + json.dumps({'entities': args.entities, 'retries': retries},
                                                 separators=(',', ':')), flush=True)
    failed = False
    for repeat in range(args.repetitions):
        order = args.concurrency if repeat % 2 == 0 else list(reversed(args.concurrency))
        for concurrency in order:
            for phase in phases(args.family):
                prefix = f'{args.case}.{repeat}.{concurrency}.{phase}'
                started_unix_ms = time.time_ns() // 1_000_000
                if phase == 'alarm':
                    row = alarm_batch(args.hosts, token, args.entities, prefix, concurrency)
                elif phase == 'workflow':
                    row = workflow_batch(args.hosts, token, args.entities, prefix, concurrency)
                elif phase == 'history':
                    row = history_window(args.hosts, token, args.family, args.entities, prefix, concurrency,
                                         args.seconds, args.admin_hosts)
                else:
                    row = window(args.hosts, token, args.family, args.entities, prefix, phase, concurrency,
                                 args.warmup if phase == 'warmup' else args.seconds, args.admin_hosts,
                                 metrics=args.raft_write_metrics and phase == 'write')
                row.update(family=args.family, repeat=repeat, started_unix_ms=started_unix_ms,
                           finished_unix_ms=time.time_ns() // 1_000_000)
                print('PRIMITIVE_COMPARE ' + json.dumps(row, separators=(',', ':')), flush=True)
                if not row['verified']:
                    # A diagnostic run keeps measuring the remaining windows;
                    # the failed window still fails the whole load.
                    if not args.continue_after_failure:
                        return 1
                    failed = True
    return 1 if failed else 0


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--family', required=True)
    parser.add_argument('--case', required=True)
    parser.add_argument('--hosts', nargs=3, required=True)
    parser.add_argument('--admin-hosts', nargs=3,
                        help='Raft voters\' admin endpoints, in node order: compare replicas after each window')
    parser.add_argument('--raft-write-metrics', action='store_true',
                        help='sample per-voter performance and log retention at write-window boundaries')
    parser.add_argument('--seconds', type=int, default=30)
    parser.add_argument('--warmup', type=int, default=5)
    parser.add_argument('--repetitions', type=int, default=2)
    parser.add_argument('--concurrency', nargs='+', type=int, default=[1, 4, 16])
    parser.add_argument('--entities', type=int, default=DEFAULT_ENTITIES)
    parser.add_argument('--continue-after-failure', action='store_true',
                        help='diagnostic: run every window after one fails; the load still fails')
    try:
        raise SystemExit(run(parser.parse_args()))
    except Exception as error:
        print('PRIMITIVE_COMPARE_FATAL ' + json.dumps({'error': str(error)}), flush=True)
        raise SystemExit(1)
