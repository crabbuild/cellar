#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Closed-loop public-binding load; run inside the separately capped client."""
import argparse
import concurrent.futures
import hashlib
import http.client
import json
import math
from pathlib import Path
import threading
import time

ENTITIES = 24
BATCH = 8


def require(condition, message):
    if not condition:
        raise ValueError(message)


class Refused(Exception):
    """The application proved this attempt never entered SQL; it cannot commit."""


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
        connection.request('POST', '/' + operation, body,
                           {'authorization': 'Bearer ' + self.token, 'content-type': 'application/json'})
        response = connection.getresponse()
        body = response.read(64 * 1024 * 1024 + 1)
        require(len(body) <= 64 * 1024 * 1024, 'response observer bound exceeded')
        detail = f'HTTP {response.status}: {body[:2048].decode(errors="replace")}'
        if refusal(response.status, body):
            raise Refused(detail)
        require(response.status == 200, detail)
        return json.loads(body)


def value_for(identity):
    digest = hashlib.sha256(identity.encode()).hexdigest()
    return digest * 4  # Exactly 256 ASCII payload bytes in every durability mode.


def matching(writes, entity, key, digest):
    """Identities among unacknowledged writes whose value a readback observed."""
    return [item['identity'] for item in writes
            if item['entity'] == entity and item['key'] == key and item['value_sha256'] == digest]


def latency_summary(micros):
    values = sorted(micros)
    def percentile(p):
        return values[math.ceil(len(values) * p) - 1] / 1000 if values else None
    return {'p50_ms': percentile(.5), 'p95_ms': percentile(.95), 'p99_ms': percentile(.99),
            'max_ms': values[-1] / 1000 if values else None}


def window(hosts, token, family, prefix, phase, concurrency, seconds):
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
                entity = ((sequence - 1) * concurrency + worker_id) % ENTITIES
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
                            # The refused try never entered SQL, so the same write
                            # may be sent again to the same ingress until the window ends.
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
                                             'identity': identity, 'error': str(error), 'mutation_outcome': 'unconfirmed' if phase != 'read' else 'read_failed'})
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
    # unconfirmed: it never entered SQL. Each refused try keeps its latency.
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
                                        'value_sha256': hashlib.sha256(value_for(error['identity']).encode()).hexdigest()}
                                       for error in errors],
                   readback_observations=[], readback_probe_pending=None, readback_probe_complete=False)
    client = None
    try:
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
                metrics = []
                for entity in range(ENTITIES):
                    metric = client.request(entity % 3, 'metrics', {'entity': entity})
                    row['queue_metric_observations'][str(entity)] = {
                        'round': row['queue_metrics_probe_round'], 'metrics': metric}
                    metrics.append(metric)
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
    return row


def run(args):
    require(args.family in ('sql', 'kv', 'queue'), 'invalid family')
    require(1 <= args.seconds <= 120 and 1 <= args.repetitions <= 5 and 1 <= args.warmup <= 30, 'invalid timing')
    require(len(args.hosts) == 3 and all(1 <= c <= 32 for c in args.concurrency), 'invalid offered topology/concurrency')
    token = Path('/config/token').read_text().strip()
    client = Client(args.hosts, token)
    try:
        for node in range(3):
            require(client.request(node, 'ready', {}) == {'family': args.family, 'entities': ENTITIES}, 'readiness identity mismatch')
        if args.family != 'queue':
            for entity in range(ENTITIES):
                if args.family == 'sql':
                    require(client.request(entity, 'setup', {'entity': entity}) is True, 'SQL setup failed')
                require(client.request(entity, 'write', {'entity': entity, 'key': 'readseed', 'value': value_for('readseed')}) is True, 'read seed failed')
    finally:
        client.close()
    for repeat in range(args.repetitions):
        order = args.concurrency if repeat % 2 == 0 else list(reversed(args.concurrency))
        for concurrency in order:
            phases = ['warmup', 'enqueue'] if args.family == 'queue' else ['warmup', 'write', 'read']
            for phase in phases:
                prefix = f'{args.case}.{repeat}.{concurrency}.{phase}'
                row = window(args.hosts, token, args.family, prefix, phase, concurrency,
                             args.warmup if phase == 'warmup' else args.seconds)
                row.update(family=args.family, repeat=repeat)
                print('PRIMITIVE_COMPARE ' + json.dumps(row, separators=(',', ':')), flush=True)
                if not row['verified']:
                    return 1
    return 0


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--family', required=True)
    parser.add_argument('--case', required=True)
    parser.add_argument('--hosts', nargs=3, required=True)
    parser.add_argument('--seconds', type=int, default=30)
    parser.add_argument('--warmup', type=int, default=5)
    parser.add_argument('--repetitions', type=int, default=2)
    parser.add_argument('--concurrency', nargs='+', type=int, default=[1, 4, 16])
    try:
        raise SystemExit(run(parser.parse_args()))
    except Exception as error:
        print('PRIMITIVE_COMPARE_FATAL ' + json.dumps({'error': str(error)}), flush=True)
        raise SystemExit(1)
