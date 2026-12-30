#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Owned Colima comparison: three capped nodes (1 vCPU/2 GiB by default), RustFS and a capped client."""
import argparse
import base64
import hashlib
import json
import math
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request

from primitive_load import (CONVERGENCE_SECONDS, MAX_CONCURRENCY, MAX_PENDING_SAMPLES, convergence_round, history_violations,
                            latency_summary, phases, value_for)
from raft_metrics import phases as metric_phases
from raft_run import ROOT, RUSTFS, input_digest, parse_manifest, require, source_manifest
sys.path.insert(0, str(ROOT / 'tools/multi-raft'))
from store_probe import probe, wait_store_ready
import store_requests

LABEL = 'io.cellule.primitive-comparison.run'
GIB = 1024**3
FAMILIES = ['sql', 'kv', 'queue', 'cell', 'fs', 'blob', 'fetch', 'workflow']
# The filesystem, Blob, fetch and Workflow classes run only on Raft cell groups, so the default
# matrix, which also measures the Fleet and bucket modes, keeps the other four.
RAFT_ONLY_FAMILIES = ['fs', 'blob', 'fetch', 'workflow']
DEFAULT_FAMILIES = [family for family in FAMILIES if family not in RAFT_ONLY_FAMILIES]
MODES = ['raft-quorum', 'raft-s3', 'fleet', 'bucket']
INSPECT = '''{"id":{{json .Id}},"image":{{json .Image}},"owner":{{json (index .Config.Labels "io.cellule.primitive-comparison.run")}},"cpus":{{.HostConfig.NanoCpus}},"memory":{{.HostConfig.Memory}},"swap":{{.HostConfig.MemorySwap}},"cpuset":{{json .HostConfig.CpusetCpus}},"state":{{json .State}},"restarts":{{.RestartCount}},"ports":{{json .NetworkSettings.Ports}}}'''
# Pressure stall and I/O counters are optional kernel features, so a missing
# file is skipped rather than failing the sample.
CGROUP = ('for f in cpu.max memory.max memory.swap.max cpu.stat memory.current memory.peak memory.events memory.stat; '
          'do echo "$f"; cat "/sys/fs/cgroup/$f"; done; '
          'for f in cpu.pressure io.pressure memory.pressure io.stat; '
          'do if [ -r "/sys/fs/cgroup/$f" ]; then echo "$f"; cat "/sys/fs/cgroup/$f"; fi; done')


DEFAULT_ENTITIES = 24
MAX_ENTITIES = 1024
MAX_CELLS_PER_GROUP = 256
# A namespace's first directory mutation pages its initial group routes up to
# the directory's `max_groups`, which `RangeDirectory::new` caps at 1,000,000;
# each node sizes that bound from the layout. Refuse wider layouts before startup.
MAX_INITIAL_GROUPS = 1_000_000


def population(family, args):
    """Service identities and RF3 layout for one family; Queue adds dead letters."""
    entities = args.entities
    if args.cells is not None:
        require(family != 'queue' or args.cells % 2 == 0, 'Queue cells pair each queue with its dead-letter cell')
        entities = args.cells // (2 if family == 'queue' else 1)
    require(1 <= entities <= (MAX_ENTITIES // 2 if family == 'queue' else MAX_ENTITIES), 'invalid service population')
    cells = entities * (2 if family == 'queue' else 1)
    width = args.cells_per_group if args.cells_per_group is not None else -(-cells // 3)
    require(1 <= width <= MAX_CELLS_PER_GROUP, 'invalid cells per group')
    groups = -(-cells // width)
    require(groups <= MAX_INITIAL_GROUPS, f'a Raft namespace initializes at most {MAX_INITIAL_GROUPS} groups')
    return {'entities': entities, 'cells': cells, 'cells_per_group': width, 'groups': groups,
            'group_cells': [min(width, cells - ordinal * width) for ordinal in range(groups)]}


def require_family_modes(families, modes):
    """Refuse a Raft-only family in a Fleet or bucket mode before any container starts."""
    raft_only = sorted(set(families) & set(RAFT_ONLY_FAMILIES))
    require(not raft_only or all(mode.startswith('raft-') for mode in modes),
            f'{", ".join(raft_only)} run only in Raft modes')


def validate_refusal_samples(row):
    """Each definitely refused try keeps its latency and is not an attempt."""
    samples = row.get('refusal_latency_us')
    require(isinstance(samples, list) and all(type(sample) is int and sample >= 0 for sample in samples)
            and type(row.get('refusals')) is int and row['refusals'] == len(samples)
            and row.get('refusal_latency') == latency_summary(samples), 'refusal accounting mismatch')
    return samples


def validate_refusals(row):
    """A definitely refused try is retried with the same identity, never counted
    as an attempt. Only a worker's last write can remain refused at window end."""
    samples, refused = validate_refusal_samples(row), row.get('refused_writes')
    require(isinstance(refused, list) and all(
                isinstance(item, dict) and type(item.get('worker')) is int
                and 0 <= item['worker'] < row['concurrency'] and type(item.get('sequence')) is int
                and item['sequence'] >= 1 and type(item.get('tries')) is int and item['tries'] >= 1
                and item.get('identity') == f"{row.get('prefix')}.{item['worker']}.{item['sequence']}"
                and isinstance(item.get('error'), str) for item in refused)
            and len({item['worker'] for item in refused}) == len(refused)
            and sum(item['tries'] for item in refused) <= row['refusals'], 'refused write ledger mismatch')
    require(row['phase'] != 'read' or not samples, 'a refused read is a failed read')


def validate_queue_ledger(row, entities):
    require(all(row.get(flag) is True for flag in ('delivery_probe_complete', 'delivery_set_verified',
                'queue_metrics_probe_complete', 'queue_settlement_verified')), 'incomplete Queue proof probes')
    batches = row.get('attempted_batches')
    require(isinstance(batches, dict) and len(batches) == row['successful_requests'], 'Queue batch ledger mismatch')
    # The exact delivery set below also proves no refused batch was enqueued.
    require(all(item['identity'] not in batches for item in row['refused_writes']), 'refused Queue batch was attempted')
    expected = {}
    for batch, messages in batches.items():
        require(isinstance(batch, str) and isinstance(messages, list) and len(messages) == 8,
                'invalid Queue attempted batch')
        value = hashlib.sha256(batch.encode()).hexdigest() * 4
        for index, message in enumerate(messages):
            identity = f'{batch}.{index}'
            require(message == {'id': identity, 'value': value} and identity not in expected,
                    'Queue attempted identity/body mismatch')
            expected[identity] = hashlib.sha256(value.encode()).hexdigest()
    require(row.get('acknowledged_message_hashes') == expected
            and len(expected) == row['acknowledged_messages'], 'Queue acknowledgement ledger mismatch')
    observations = row.get('delivery_observations')
    require(isinstance(observations, dict) and set(observations) == {'0', '1', '2'}, 'missing Queue delivery observer')
    observed, deliveries = {}, 0
    for observation in observations.values():
        require(isinstance(observation, dict) and type(row.get('delivery_probe_round')) is int
                and row['delivery_probe_round'] > 0 and type(observation.get('round')) is int
                and observation['round'] == row['delivery_probe_round']
                and isinstance(observation.get('messages'), dict), 'stale/incomplete Queue delivery round')
        for identity, delivery in observation['messages'].items():
            require(isinstance(delivery, list) and len(delivery) == 2 and type(delivery[1]) is int
                    and delivery[1] > 0 and delivery[0] == expected.get(identity), 'Queue observed identity/body mismatch')
            observed[identity] = delivery[0]
            deliveries += delivery[1]
    require(observed == expected and len(observed) == row['delivered_messages']
            and deliveries - len(observed) == row.get('duplicate_deliveries'), 'Queue delivery ledger mismatch')
    metrics, observations = row.get('queue_metrics'), row.get('queue_metric_observations')
    require(isinstance(metrics, list) and len(metrics) == entities and isinstance(observations, dict)
            and set(observations) == {str(entity) for entity in range(entities)}, 'missing Queue metrics observer')
    for entity, metric in enumerate(metrics):
        observation = observations[str(entity)]
        require(isinstance(observation, dict) and type(row.get('queue_metrics_probe_round')) is int
                and row['queue_metrics_probe_round'] > 0 and type(observation.get('round')) is int
                and observation['round'] == row['queue_metrics_probe_round'] and observation.get('metrics') == metric,
                'stale/incomplete Queue metrics round')
        require(isinstance(metric, dict) and all(
                    type(metric.get(key)) is int and metric[key] >= 0
                    or type(metric.get(key)) is float and math.isfinite(metric[key])
                    and metric[key] >= 0 and metric[key].is_integer()
                    for key in ('backlog', 'dead')),
                'invalid Queue settlement counts')


def validate_write_ledger(row, entities):
    require(type(row.get('concurrency')) is int, 'invalid write concurrency')
    require(isinstance(row.get('prefix'), str) and row['prefix'], 'missing write identity prefix')
    require(row.get('readback_probe_complete') is True and row.get('readback_probe_pending') is None,
            'incomplete write readback probes')
    require(row.get('unconfirmed_writes') == [], 'unconfirmed write ledger cannot qualify')
    workers = row.get('producer_workers')
    require(isinstance(workers, list) and len(workers) == row['concurrency'], 'missing write producer')
    expected, refused, total = {}, {}, 0
    def write(worker, sequence):
        entity = ((sequence - 1) * row['concurrency'] + worker) % entities
        key, identity = f"{row['prefix']}.{worker}", f"{row['prefix']}.{worker}.{sequence}"
        value = hashlib.sha256(identity.encode()).hexdigest() * 4
        return {'entity': entity, 'key': key, 'identity': identity,
                'value_sha256': hashlib.sha256(value.encode()).hexdigest()}
    for worker, producer in enumerate(workers):
        require(isinstance(producer, dict) and type(producer.get('worker')) is int
                and producer['worker'] == worker and type(producer.get('attempts')) is int
                and type(producer.get('acknowledged')) is int
                and producer['attempts'] == producer['acknowledged'] >= 0
                and type(producer.get('refused')) is int and producer['refused'] in (0, 1),
                'write producer accounting mismatch')
        count = producer['acknowledged']
        total += count
        # Writes rotate through every entity, so the last `entities` successful
        # calls include the latest acknowledgement for every key this worker can reach.
        for sequence in range(max(1, count - entities + 1), count + 1):
            acknowledged_write = write(worker, sequence)
            expected[acknowledged_write['entity'], acknowledged_write['key']] = acknowledged_write
        if producer['refused']:
            refused[worker] = dict(write(worker, count + 1), worker=worker, sequence=count + 1)
    require(total == row['attempts'] == row['successful_requests'], 'write totals differ from producers')
    names = ('worker', 'sequence', 'entity', 'key', 'identity', 'value_sha256')
    require(len(row['refused_writes']) == len(refused)
            and all({name: item.get(name) for name in names} == refused.get(item['worker'])
                    for item in row['refused_writes']), 'refused write identity/body mismatch')
    absent = {(item['entity'], item['key']) for item in refused.values()} - set(expected)
    acknowledged = row.get('acknowledged_writes')
    require(isinstance(acknowledged, list) and len(acknowledged) == len(expected), 'missing acknowledged write')
    observed_keys = set()
    for acknowledged_write in acknowledged:
        require(isinstance(acknowledged_write, dict) and type(acknowledged_write.get('entity')) is int
                and isinstance(acknowledged_write.get('key'), str), 'invalid acknowledged write key')
        key = acknowledged_write['entity'], acknowledged_write['key']
        require(key not in observed_keys and acknowledged_write == expected.get(key), 'write identity/body mismatch')
        observed_keys.add(key)
    observations = row.get('readback_observations')
    require(isinstance(observations, list) and len(observations) == len(expected) + len(absent)
            and type(row.get('verified_keys')) is int and row['verified_keys'] == len(expected),
            'missing write readback observation')
    observed_keys = set()
    for observation in observations:
        require(isinstance(observation, dict) and type(observation.get('entity')) is int
                and isinstance(observation.get('key'), str), 'invalid write readback key')
        key = observation['entity'], observation['key']
        acknowledged_write = expected.get(key)
        require(key not in observed_keys and (acknowledged_write is not None or key in absent),
                'duplicate/foreign readback key')
        if acknowledged_write is None:
            # The key's only write was refused, so it was never written.
            expected_observation = {'entity': key[0], 'key': key[1], 'expected_identity': None,
                                    'expected_sha256': None, 'observed_type': 'NoneType', 'observed_sha256': None}
        else:
            expected_observation = {'entity': key[0], 'key': key[1], 'expected_identity': acknowledged_write['identity'],
                                    'expected_sha256': acknowledged_write['value_sha256'], 'observed_type': 'str',
                                    'observed_sha256': acknowledged_write['value_sha256']}
        expected_observation.update(matching_unconfirmed_identities=[], matching_refused_identities=[])
        require(observation == expected_observation, 'write readback identity/body mismatch')
        observed_keys.add(key)


def save(path, value):
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps(value, indent=2) + '\n')
    temporary.replace(path)


def parse_cgroup(value, cpus=1, memory=2 * GIB):
    result, name = {}, None
    for line in value.splitlines():
        if '.' in line and ' ' not in line:
            name = line
            result[name] = {}
        elif name in ('cpu.max', 'memory.max', 'memory.swap.max', 'memory.current', 'memory.peak'):
            result[name] = line
        elif name.endswith('.pressure'):
            # `some avg10=0.00 avg60=0.00 avg300=0.00 total=123`: total stall in µs.
            kind, *fields = line.split()
            result[name][kind] = {key: int(value) if key == 'total' else float(value)
                                  for key, value in (field.split('=', 1) for field in fields)}
        elif name == 'io.stat':
            # `254:0 rbytes=1 wbytes=2 rios=3 wios=4 dbytes=0 dios=0` per device.
            device, *fields = line.split()
            result[name][device] = {key: int(value) for key, value in (field.split('=', 1) for field in fields)}
        else:
            key, number = line.split()
            result[name][key] = int(number)
    quota, period = result['cpu.max'].split()
    require(quota != 'max' and int(quota) == cpus * int(period), 'cgroup CPU ceiling differs from the requested cores')
    require(int(result['memory.max']) == memory and int(result['memory.swap.max']) == 0,
            'cgroup memory/swap ceiling differs from the requested memory/no swap')
    return result


def validate_convergence(row):
    """Every group quiesced on all three voters with equal selected manifests."""
    evidence = row.get('convergence')
    require(isinstance(evidence, dict) and evidence.get('settled') is True and evidence.get('divergent') == []
            and convergence_round(evidence.get('observations')) == (True, []), 'replicas did not converge')


def validate_history_row(row, args, entities):
    """Recheck a history window's operations for linearizability from its raw ledger."""
    require(row['verified'] and row.get('history_verified') is True and not row['errors'], 'failed/unverified history window')
    require(row['requested_seconds'] == args.seconds and row['elapsed_seconds'] >= args.seconds, 'short history window')
    operations, prefix = row.get('operations'), row.get('prefix')
    require(isinstance(operations, list) and isinstance(prefix, str) and prefix, 'missing history ledger')
    sequences = {}
    for operation in operations:
        require(isinstance(operation, dict) and operation.get('op') in ('read', 'write')
                and type(operation.get('worker')) is int and 0 <= operation['worker'] < row['concurrency']
                and type(operation.get('start_ns')) is int and type(operation.get('end_ns')) is int
                and 0 <= operation['start_ns'] <= operation['end_ns'], 'invalid history operation')
        worker = operation['worker']
        owner = worker if operation['op'] == 'write' else (worker + 1) % row['concurrency']
        require(operation.get('entity') == owner % entities and operation.get('key') == f'{prefix}.{owner}',
                'history register differs from its single writer')
        if operation['op'] == 'write':
            sequences[worker] = sequences.get(worker, 0) + 1
            require(operation.get('outcome') in ('ok', 'refused')
                    and operation.get('identity') == f'{prefix}.{worker}.{sequences[worker]}', 'history write identity mismatch')
        else:
            digest = operation.get('observed_sha256')
            require(digest is None or isinstance(digest, str) and len(digest) == 64, 'invalid history read observation')
    completed = [operation for operation in operations if operation['op'] == 'read' or operation['outcome'] == 'ok']
    require(row['successful_requests'] == row['attempts'] == len(completed) == len(row['success_latency_us']) > 0
            and row['success_latency'] == latency_summary(row['success_latency_us']), 'history accounting mismatch')
    require(math.isclose(row['requests_per_second'], row['successful_requests'] / row['elapsed_seconds'], rel_tol=1e-10),
            'history rate accounting mismatch')
    validate_refusals(row)
    require(sorted(item['identity'] for item in row['refused_writes'])
            == sorted(operation['identity'] for operation in operations
                      if operation['op'] == 'write' and operation['outcome'] == 'refused'), 'history refusal ledger mismatch')
    violations = history_violations(operations, {})
    require(not violations and row.get('history_violation_count') == 0, 'history is not linearizable')


def correctness_summary(rows):
    """Correctness evidence across every emitted window, qualified or not."""
    summary = {'convergence_checks': 0, 'converged': 0, 'divergent': 0, 'unconverged': 0,
               'unconfirmed_writes': 0, 'resolved_committed': 0, 'resolved_not_committed': 0, 'unresolved': 0,
               'resolved_history_mismatches': 0, 'history_windows': 0, 'linearizable_histories': 0,
               'history_violations': 0}
    for row in rows:
        if 'convergence' in row:
            summary['convergence_checks'] += 1
            evidence = row['convergence'] or {}
            summary['converged' if evidence.get('settled') else 'divergent' if evidence.get('divergent') else 'unconverged'] += 1
        summary['unconfirmed_writes'] += sum(error.get('mutation_outcome') == 'unconfirmed' for error in row.get('errors', []))
        for item in row.get('ambiguity_resolution') or []:
            summary['resolved_' + item['resolution'] if item['resolution'] != 'unresolved' else 'unresolved'] += 1
        summary['resolved_history_mismatches'] += len(row.get('resolved_history_mismatches') or [])
        if row.get('phase') == 'history':
            summary['history_windows'] += 1
            summary['linearizable_histories'] += row.get('history_verified') is True
            summary['history_violations'] += row.get('history_violation_count') or 0
    resolved = summary['resolved_committed'] + summary['resolved_not_committed'] + summary['unresolved']
    summary['unresolved'] += summary['unconfirmed_writes'] - resolved
    return summary


ALARM_STATE_FIELDS = {'due_ms', 'attempts', 'retry', 'counted_retry', 'claimed'}


def valid_alarm_state(alarm, running=False):
    """An installed alarm's diagnostic counters. Raft counts claims; the SQLite
    runtime reports neither claims nor claim state. Each failed firing follows
    its own claim, and a running Raft handler holds the current claim."""
    if not isinstance(alarm, dict) or set(alarm) != ALARM_STATE_FIELDS or not all(
            type(alarm[key]) is int and alarm[key] >= 0 for key in ('due_ms', 'retry', 'counted_retry')):
        return False
    if alarm['counted_retry'] > alarm['retry'] or (alarm['attempts'] is None) != (alarm['claimed'] is None):
        return False
    if alarm['attempts'] is None:
        return True
    return (type(alarm['attempts']) is int and type(alarm['claimed']) is bool
            and (alarm['claimed'] or not running)
            and alarm['retry'] <= alarm['attempts'] - int(alarm['claimed']))


def validate_alarm_evidence(row, labels, observations):
    """Firing records, pending traces and lateness agree with the cells' replies."""
    lateness, retried = {}, []
    for entity in sorted(observations, key=int):
        observation = observations[entity]
        value = observation['value']
        require(type(observation.get('offset_ms')) is int and observation['offset_ms'] >= 0
                and type(value.get('now_ms')) is int and value.get('next_due_ms') is None
                and value.get('scheduled_ms') is None and value.get('alarm') is None,
                'settled alarm still installed')
        firings = value.get('firings')
        require(isinstance(firings, dict) and set(firings) == set(value['fired']), 'alarm firing record ledger mismatch')
        for firing in firings.values():
            require(isinstance(firing, dict) and set(firing) == {'scheduled_ms', 'fired_ms', 'alarm'}
                    and type(firing['scheduled_ms']) is int and type(firing['fired_ms']) is int
                    and valid_alarm_state(firing['alarm'], running=True), 'invalid alarm firing record')
        firing = firings[labels[entity]]
        lateness[entity] = firing['fired_ms'] - firing['scheduled_ms']
        alarm = firing['alarm']
        if (alarm['attempts'] or 0) > 1 or alarm['retry'] > 0:
            retried.append({'entity': int(entity), 'attempts': alarm['attempts'], 'retry': alarm['retry'],
                            'counted_retry': alarm['counted_retry']})
    require(row.get('fire_lateness_ms') == lateness
            and row.get('fire_lateness') == latency_summary([ms * 1000 for ms in lateness.values()])
            and row.get('retried_firings') == retried, 'alarm lateness differs from firing records')
    require(row.get('pending_alarm_states') == [], 'alarm settlement mismatch')
    traces = row.get('pending_traces')
    require(isinstance(traces, dict) and set(traces) <= set(labels), 'invalid pending alarm traces')
    for trace in traces.values():
        samples = trace.get('samples') if isinstance(trace, dict) else None
        require(isinstance(samples, list) and 1 <= len(samples) <= MAX_PENDING_SAMPLES
                and type(trace.get('count')) is int and trace['count'] >= len(samples), 'invalid pending alarm trace')
        for earlier, sample in zip([None] + samples, samples):
            require(isinstance(sample, dict) and set(sample) == {'round', 'offset_ms', 'now_ms', 'next_due_ms', 'alarm'}
                    and type(sample['round']) is int and 1 <= sample['round'] < row['fired_probe_round']
                    and type(sample['offset_ms']) is int and sample['offset_ms'] >= 0
                    and type(sample['now_ms']) is int and type(sample['next_due_ms']) is int
                    and valid_alarm_state(sample['alarm']) and sample['alarm']['due_ms'] == sample['next_due_ms']
                    and (earlier is None or (earlier['round'] < sample['round']
                                             and earlier['offset_ms'] <= sample['offset_ms'])),
                    'invalid pending alarm sample')


def validate_alarm_row(row, entities):
    """Every cell armed exactly one labelled alarm, and each fired exactly once."""
    require(row['verified'] and not row['errors'] and row.get('entities') == entities, 'failed/unverified alarm batch')
    require(row['successful_requests'] == row['attempts'] == entities == len(row['attempt_latency_us'])
            == len(row['success_latency_us']), 'alarm request accounting mismatch')
    require(row['attempt_latency'] == latency_summary(row['attempt_latency_us'])
            and row['success_latency'] == latency_summary(row['success_latency_us']), 'latencies differ from raw samples')
    require(row['elapsed_seconds'] > 0 and math.isclose(row['requests_per_second'], entities / row['elapsed_seconds'], rel_tol=1e-10),
            'alarm rate accounting mismatch')
    # A refused arm is resent with its label; a qualified batch armed every cell.
    validate_refusal_samples(row)
    require(row.get('refused_arms') == [], 'an alarm arm remained refused')
    labels = row.get('armed_labels')
    require(labels == {str(entity): f"{row['prefix']}.{entity}" for entity in range(entities)}, 'alarm label ledger mismatch')
    observations = row.get('fired_observations')
    require(row.get('fired_probe_complete') is True and isinstance(observations, dict)
            and set(observations) == set(labels), 'incomplete alarm firing probe')
    for entity, observation in observations.items():
        value = observation.get('value') if isinstance(observation, dict) else None
        require(observation.get('round') == row['fired_probe_round'] and isinstance(value, dict)
                and value.get('pending') is False and isinstance(value.get('fired'), dict)
                and value['fired'].get(labels[entity]) == 1
                and all(type(count) is int and count == 1 for count in value['fired'].values()),
                'alarm fired zero or multiple times')
    require(row.get('missing_alarms') == [] and row.get('duplicate_alarms') == [] and row.get('pending_alarms') == [],
            'alarm settlement mismatch')
    require(row['fire_complete_seconds'] >= row['elapsed_seconds'], 'alarm completion precedes arming')
    validate_alarm_evidence(row, labels, observations)


def workflow_creations(family, args, entities):
    """Instances a Workflow run creates beyond its seeds: one per identity per batch."""
    return entities * args.repetitions * len(args.concurrency) if family == 'workflow' else 0


def validate_workflow_row(row, entities):
    """Every identity created one fresh instance, and each completed exactly
    with its own echoed value."""
    require(row['verified'] and not row['errors'] and not row.get('refused_creates')
            and row.get('entities') == entities, 'failed/unverified workflow batch')
    require(row['successful_requests'] == row['attempts'] == entities == len(row['attempt_latency_us'])
            == len(row['success_latency_us']), 'workflow request accounting mismatch')
    require(row['attempt_latency'] == latency_summary(row['attempt_latency_us'])
            and row['success_latency'] == latency_summary(row['success_latency_us'])
            and row['refusal_latency'] == latency_summary(row['refusal_latency_us'])
            and row['refusals'] == len(row['refusal_latency_us']), 'latencies differ from raw samples')
    require(row['elapsed_seconds'] > 0 and math.isclose(row['requests_per_second'], entities / row['elapsed_seconds'], rel_tol=1e-10),
            'workflow rate accounting mismatch')
    instances = row.get('created_instances')
    require(isinstance(instances, dict) and set(instances) == {str(entity) for entity in range(entities)}
            and len(set(instances.values())) == entities, 'workflow instance ledger mismatch')
    observations = row.get('status_observations')
    require(row.get('status_probe_complete') is True and isinstance(observations, dict)
            and set(observations) == set(instances), 'incomplete workflow status probe')
    for entity, observation in observations.items():
        value = observation.get('value') if isinstance(observation, dict) else None
        output = value.get('output') if isinstance(value, dict) else None
        require(isinstance(value, dict) and value.get('state') == 'complete' and isinstance(output, dict)
                and output.get('value') == value_for(instances[entity]), 'workflow instance did not complete exactly')
    require(row.get('incomplete_instances') == [] and row.get('failed_instances') == []
            and row.get('mismatched_outputs') == [], 'workflow settlement mismatch')
    require(row['complete_seconds'] >= row['elapsed_seconds'], 'workflow completion precedes creation')


def validate_rows(rows, family, args, entities, raft=False):
    expected = [(repeat, concurrency, phase)
                for repeat in range(args.repetitions)
                for concurrency in (args.concurrency if repeat % 2 == 0 else list(reversed(args.concurrency)))
                for phase in phases(family)]
    require([(r['repeat'], r['concurrency'], r['phase']) for r in rows] == expected, 'incomplete/reordered workload matrix')
    for row in rows:
        # Raft voters compare their selected manifests after every mutating window.
        if raft and row['phase'] in ('warmup', 'write', 'enqueue', 'history'):
            validate_convergence(row)
        if row['phase'] == 'history':
            require(row['family'] == family, 'failed/unverified window')
            validate_history_row(row, args, entities)
            continue
        if row['phase'] == 'alarm':
            require(row['family'] == family, 'failed/unverified window')
            validate_alarm_row(row, entities)
            continue
        if row['phase'] == 'workflow':
            require(row['family'] == family, 'failed/unverified window')
            validate_workflow_row(row, entities)
            continue
        duration = args.warmup if row['phase'] == 'warmup' else args.seconds
        require(row['family'] == family and row['verified'] and not row['errors'], 'failed/unverified window')
        require(row['requested_seconds'] == duration and row['elapsed_seconds'] >= duration, 'short measurement window')
        require(row['successful_requests'] == row['attempts'] == len(row['attempt_latency_us']) == len(row['success_latency_us']) > 0,
                'request accounting mismatch')
        require(row['attempt_latency'] == latency_summary(row['attempt_latency_us'])
                and row['success_latency'] == latency_summary(row['success_latency_us']), 'latencies differ from raw samples')
        require(math.isclose(row['requests_per_second'], row['successful_requests'] / row['elapsed_seconds'], rel_tol=1e-10), 'rate accounting mismatch')
        validate_refusals(row)
        if family == 'queue':
            validate_queue_ledger(row, entities)
            require(row['acknowledged_messages'] == row['successful_requests'] * 8 == row['delivered_messages']
                    and not row['missing_messages'] and not row['extra_messages']
                    and all(m['backlog'] == m['dead'] == 0 for m in row['queue_metrics']), 'Queue delivery/settlement accounting mismatch')
            require(row['enqueue_and_drain_seconds'] >= row['elapsed_seconds']
                    and math.isclose(row['enqueue_messages_per_second'], row['acknowledged_messages'] / row['elapsed_seconds'], rel_tol=1e-10)
                    and math.isclose(row['verified_messages_per_second_including_drain'], row['acknowledged_messages'] / row['enqueue_and_drain_seconds'], rel_tol=1e-10), 'Queue rate accounting mismatch')
        elif row['phase'] != 'read':
            validate_write_ledger(row, entities)


class Limits:
    """Container limits by slot: 0-2 are the nodes, 3 the store, 4 the load and 5 the request counter.

    Every slot owns a disjoint CPU set. The nodes' CPU and memory and the
    store's memory vary; the store, load and counter keep one CPU each, the
    load 2 GiB and the counter 256 MiB.
    """

    def __init__(self, node_cpus=1, node_memory_gib=2, store_memory_gib=4):
        require(node_cpus in (1, 2) and node_memory_gib in (2, 3, 4), 'unsupported node limits')
        require(store_memory_gib in range(2, 9), 'unsupported store memory')
        self.node_cpus, self.node_memory_gib = node_cpus, node_memory_gib
        self.store_memory_gib = store_memory_gib

    def cpus(self, slot):
        return self.node_cpus if slot < 3 else 1

    def memory(self, slot):
        # RustFS holds metadata and page cache in its cgroup; 2 GiB ran out within one Fleet case.
        if slot == 5:
            return GIB // 4
        return (self.node_memory_gib if slot < 3 else self.store_memory_gib if slot == 3 else 2) * GIB

    def cpuset(self, slot):
        first = slot * self.node_cpus if slot < 3 else 3 * self.node_cpus + slot - 3
        return ','.join(str(cpu) for cpu in range(first, first + self.cpus(slot)))

    def arguments(self, slot):
        memory = f'{self.memory(slot) // 2**20}m'
        return ['--cpus', str(self.cpus(slot)), '--cpuset-cpus', self.cpuset(slot), '--memory', memory,
                '--memory-swap', memory, '--pids-limit', '512', '--ulimit', 'nofile=65536:65536']

    def matches(self, state, slot):
        memory = self.memory(slot)
        return (state['cpus'], state['memory'], state['swap'], state['cpuset']) == (
            self.cpus(slot) * 10**9, memory, memory, self.cpuset(slot))


class Engine:
    def __init__(self, context, env, limits=None):
        self.context, self.env = context, env
        self.limits = limits or Limits()

    def call(self, *args):
        process = subprocess.run(['docker', '--context', self.context, *args], env=self.env,
                                 capture_output=True, text=True, timeout=240)
        require(process.returncode == 0, f'Docker {args[0]} failed; command/environment omitted')
        return (process.stdout + (process.stderr if args[0] == 'logs' else '')).strip()

    def inspect(self, container):
        return json.loads(self.call('inspect', '--format', INSPECT, container))

    def owned(self, container, run_id, cpu, image=None):
        state = self.inspect(container)
        require(state['id'] == container and state['owner'] == run_id, 'container identity/ownership changed')
        require(self.limits.matches(state, cpu), 'container limits changed')
        require(image is None or state['image'] == image, 'container image changed')
        return state


def data_bind(path):
    require(path.startswith('/') and path != '/' and ',' not in path and '\n' not in path,
            'data mounts must be absolute Docker host paths without commas')
    return ['--mount', f'type=bind,source={path},destination=/data']


def disk_devices(mountinfo):
    """Read one container's view of the tested /data and root filesystems."""
    mounts = {}
    for line in mountinfo.splitlines():
        left, right = line.split(' - ', 1)
        fields = left.split()
        if fields[4] in ('/', '/data'):
            require(fields[4] not in mounts, 'ambiguous container data mount')
            filesystem, source, _ = right.split()
            mounts[fields[4]] = {'device': fields[2], 'filesystem': filesystem, 'source': source}
    data = mounts.get('/data')
    require(data is not None and '/' in mounts and data['device'] != mounts['/']['device']
            and data['source'].startswith('/dev/'), 'data mount needs a block-backed filesystem')
    return data


def case_data_mounts(args, engine, prefix, owner):
    if args.data_mounts is None:
        names = [prefix + f'-node{i}' for i in range(1, 4)] + [prefix + '-store']
        for name in names:
            engine.call('volume', 'create', '--label', owner, name)
        return [['-v', name + ':/data'] for name in names], None
    specs = [data_bind(path) for path in args.data_mounts]
    devices = [disk_devices(engine.call(
        'run', '--rm', '--network', 'none', '--label', owner, *engine.limits.arguments(slot),
        *spec, '--entrypoint', 'sh', args.image, '-ec',
        'test -z "$(find /data -mindepth 1 -maxdepth 1 -print -quit)"; cat /proc/self/mountinfo',
    )) for slot, spec in enumerate(specs)]
    require(len({disk['device'] for disk in devices}) == len(specs),
            'voters and RustFS must use distinct block devices')
    return specs, dict(zip(('voter1', 'voter2', 'voter3', 'rustfs'), devices))


def summarize_write_metrics(row, group_count):
    samples = row.get('write_metrics')
    require(isinstance(samples, dict) and set(samples) == {'before', 'after'},
            'missing write-window metrics')
    retention, boundaries = {}, {}
    for endpoint, snapshots in samples.items():
        retained = {sample['node']: sample['retained_entries'] for sample in snapshots}
        require(set(retained) == {1, 2, 3} and all(
            isinstance(entries, list) and len(entries) == group_count
            and all(type(entry) is int and entry >= 0 for entry in entries)
            for entries in retained.values()), 'invalid retained group entries')
        retention[endpoint] = retained
        boundaries[endpoint] = [{key: sample[key] for key in ('node', 'started_ns', 'finished_ns', 'sample')}
                                for sample in snapshots]
    parsed = metric_phases({'measurement': boundaries}, False)['measurement']
    nodes, acknowledged = {}, row['successful_requests']
    for sample in parsed:
        node = sample['node']
        operations = sample['operations']
        syncs = operations['engine_file_sync']['count']
        nodes[node] = {'engine_file_syncs': syncs,
                       'engine_file_syncs_per_ack': syncs / acknowledged if acknowledged else None,
                       'retained_entries_before': retention['before'][node],
                       'retained_entries_after': retention['after'][node],
                       'settlement': operations['cell_root_settle'],
                       'append_wait': operations['cell_root_settle_append_wait']}
    return {'concurrency': row['concurrency'], 'repeat': row['repeat'], 'acknowledged': acknowledged,
            'acknowledgement_p99_ms': row['success_latency']['p99_ms'], 'voters': nodes}


def sample_container(engine, container, run_id, cpu, image, load):
    """A successful load may exit between inspect and exec; retain its terminal state."""
    def terminal(state):
        require(container == load and not state['state']['Running']
                and state['state']['ExitCode'] == 0 and not state['state']['OOMKilled']
                and state['restarts'] == 0, 'node/store exited or load failed during sampling')
        return None, state

    state = engine.owned(container, run_id, cpu, image)
    require(state['restarts'] == 0 and not state['state']['OOMKilled'], 'container restarted or OOM during sampling')
    if not state['state']['Running']:
        return terminal(state)
    try:
        raw = engine.call('exec', container, 'sh', '-c', CGROUP)
    except ValueError:
        # Recheck ownership and limits as well as process status. An exec failure
        # on a running container remains a failure, including for the load.
        state = engine.owned(container, run_id, cpu, image)
        if state['state']['Running']:
            raise
        return terminal(state)
    return parse_cgroup(raw, engine.limits.cpus(cpu), engine.limits.memory(cpu)), None


def port(state, container_port):
    bindings = state['ports'][str(container_port) + '/tcp']
    require(len(bindings) == 1 and bindings[0]['HostIp'] == '127.0.0.1', 'public port is not loopback-only')
    return int(bindings[0]['HostPort'])


def request(url, token, method='GET'):
    query = urllib.request.Request(url, method=method, headers={'authorization': 'Bearer ' + token})
    try:
        with urllib.request.urlopen(query, timeout=20) as response:
            return json.load(response)
    except urllib.error.HTTPError as error:
        with error:
            detail = error.read(4096).decode(errors='replace')
        raise ValueError(f'admin HTTP {error.code}: {detail}') from None


def rows_from(path):
    return [json.loads(line.removeprefix('PRIMITIVE_COMPARE ')) for line in path.read_text().splitlines() if line.startswith('PRIMITIVE_COMPARE ')]


def capture_raft_failure(bases, token):
    """Observe each live owner before shutdown; missing nodes remain explicit."""
    evidence = {'scope':'after failure, before shutdown','observations':[],'errors':[]}
    for node, base in enumerate(bases, 1):
        try:
            evidence['observations'].append(request(base + '/state', token))
        except Exception as error:
            evidence['errors'].append({'node':node,'error':str(error)})
    return evidence


def queue_failure_evidence(row):
    """Join ambiguous batches to observations from the current probe rounds."""
    deliveries_by_node = {
        int(node) + 1: probe['messages']
        for node, probe in row['delivery_observations'].items()
        if probe['round'] == row['delivery_probe_round']
    }
    batches = []
    for failure in row['errors']:
        identity = failure['identity']
        entity = failure['entity']
        offered = row['attempted_batches'][identity]
        deliveries = []
        for message in offered:
            message_id = message['id']
            digest = hashlib.sha256(message['value'].encode()).hexdigest()
            for node, observed in sorted(deliveries_by_node.items()):
                if message_id in observed:
                    body, count = observed[message_id]
                    deliveries.append({'identity': message_id, 'node': node,
                                       'body_matches': body == digest, 'count': count})
        metrics = row['queue_metric_observations'].get(str(entity))
        batches.append({
            'identity': identity,
            'entity': entity,
            'expected_messages': len(offered),
            'delivery_observations': deliveries,
            'queue_metrics': (metrics['metrics']
                              if metrics and metrics['round'] == row['queue_metrics_probe_round'] else None),
        })
    return {
        'observed_nodes': sorted(deliveries_by_node),
        'delivery_probe_complete': row['delivery_probe_complete'],
        'queue_metrics_probe_complete': row['queue_metrics_probe_complete'],
        'acknowledged_messages_without_matching_observation': sorted(
            identity for identity, digest in row['acknowledged_message_hashes'].items()
            if not any(seen.get(identity, (None, 0))[0] == digest for seen in deliveries_by_node.values())),
        'unconfirmed_batches': batches,
    }


def record_load_evidence(case_dir, record):
    """Index emitted windows even when a controller failure bypassed normal collection."""
    log_path = case_dir / 'load.log'
    rows = rows_from(log_path)
    index = case_dir / 'windows.json'
    if index.exists():
        require(json.loads(index.read_text()) == rows, 'window index differs from retained load log')
    else:
        save(index, rows)
    record['windows'] = [{key:value for key,value in row.items() if key not in ('attempt_latency_us','success_latency_us','refusal_latency_us','attempted_batches','operations','write_metrics')} for row in rows]
    for row, window in zip(rows, record['windows']):
        if row['family'] == 'queue' and not row['verified']:
            window['queue_failure_evidence'] = queue_failure_evidence(row)
    # Unmeasured setup retries of idempotent seeding remain visible evidence.
    record['setup'] = [json.loads(line.removeprefix('PRIMITIVE_SETUP ')) for line in log_path.read_text().splitlines()
                       if line.startswith('PRIMITIVE_SETUP ')]
    record['load_log_sha256'] = hashlib.sha256(log_path.read_bytes()).hexdigest()
    return rows


def attach_store_requests(engine, record, rows, case_dir):
    """Stop the request counter and add each window's store requests to its record."""
    counter = record['store_request_counter']
    # SIGINT makes tcpdump flush and report its kernel drop count.
    engine.call('kill', '--signal', 'INT', counter)
    engine.call('wait', counter)
    logs = engine.call('logs', counter)
    engine.call('rm', counter)
    samples, dropped = store_requests.parse(logs, logs)
    require(dropped == 0, 'store request counter dropped packets or did not report')
    with (case_dir / 'store-requests.tsv').open('w') as out:
        out.writelines(f'{at}\t{method}\t{area}\n' for at, method, area in samples)
    # Shutdown rebuilds `windows`, so the counts stay here, in window order.
    # Window stamps and tcpdump's share the VM kernel's wall clock.
    record['store_requests'] = {'requests': len(samples), 'dropped': dropped, 'windows': [
        {'phase': row['phase'], 'concurrency': row['concurrency'], 'repeat': row['repeat'],
         **store_requests.window_counts(samples, row['started_unix_ms'], row['finished_unix_ms'],
                                        row.get('successful_requests') or 0)}
        for row in rows]}


def serving_leaders(observations, family, layout, archive_background_interval_ms=None):
    """Ready grants serving leadership; healthy followers do not report ready."""
    total, count = layout['cells'], layout['groups']
    require(len(observations) == 3, 'three node observations required')
    expected_counts = {'durable_groups':count, 'attached_groups':count, 'unattached_groups':0,
                       'dormant_groups':0, 'pending_groups':0}
    for index, state in enumerate(observations):
        require(state.get('node') == index + 1, 'observation does not match its node endpoint')
        profile = state.get('profile', {})
        require(profile.get('family') == family and profile.get('logicalCells') == total
                and profile.get('entities') == layout['entities']
                and profile.get('groups') == count and profile.get('votersPerGroup') == 3
                and profile.get('cellsPerGroup') == layout['cells_per_group'], 'wrong declared Raft population')
        if archive_background_interval_ms is not None:
            observed_interval = profile.get('archiveBackgroundIntervalMs')
            require(type(observed_interval) is int and observed_interval == archive_background_interval_ms,
                    'node did not apply the requested archive background interval')
        declared = profile.get('layout', {}).get('groups', [])
        require([group.get('cells') for group in declared] == layout['group_cells'], 'wrong declared group partition')
        require(profile == observations[0]['profile'], 'node profiles differ')
        groups = state.get('groups', [])
        require(len(groups) == count and [g.get('cells') for g in groups] == layout['group_cells'],
                'incomplete enrolled replica population')
        counts = state.get('resources', {}).get('physical_counts', {})
        require(all(counts.get(key) == value for key, value in expected_counts.items()), 'incomplete physical group inventory')
    result = []
    for ordinal in range(count):
        groups = [state['groups'][ordinal] for state in observations]
        leaders = {group.get('leader') for group in groups}
        terms = {group.get('term') for group in groups}
        require(len(leaders) == 1 and all(type(value) is int and 1 <= value <= 3 for value in leaders), 'no coherent group leader')
        require(len(terms) == 1 and all(type(value) is int and value > 0 for value in terms), 'replica terms differ')
        leader = next(iter(leaders))
        require(all(group.get('ready') is (index + 1 == leader) for index, group in enumerate(groups)),
                'serving leader not ready or another replica reports serving readiness')
        result.append(leader)
    return result


def case(args, engine, report, family, mode, config, token):
    run_id = report['run_id']
    layout = population(family, args)
    entities = layout['entities']
    stem = f'{family}-{mode}'
    prefix = f'cellule-pc-{run_id}-{stem}'
    owner = f'{LABEL}={run_id}'
    case_dir = args.output / stem
    case_dir.mkdir(mode=0o700)
    record = {'family': family, 'mode': mode, 'status': 'STARTING', 'resources': [], 'nodes': [], 'containers': [],
              'population': layout if mode.startswith('raft-') else {'entities': entities},
              'acknowledgement': {'raft-quorum':'RF3 Raft quorum', 'raft-s3':'RF3 Raft quorum and shared-store publication',
                                  'fleet':'Fleet peer replication or bucket proof', 'bucket':'shared-store bucket proof'}[mode]}
    report['cases'].append(record)
    save(args.output / 'run.json', report)
    def checkpoint():
        save(case_dir / 'record.json', record)
        save(args.output / 'run.json', report)
    owned = []
    store = None
    bases = []
    try:
        network = engine.call('network', 'create', '--label', owner, '--subnet', args.subnet, prefix)
        record['network'] = network
        network_prefix = args.subnet.rsplit('.', 1)[0]
        config_volume = prefix + '-config'
        engine.call('volume', 'create', '--label', owner, config_volume)
        helper = engine.call('create', '--name', prefix + '-config-copy', '--label', owner, '--network', 'none', '-v', config_volume + ':/config', '--entrypoint', '/bin/true', args.image)
        record['config_helper'] = helper
        engine.call('cp', str(config) + '/.', helper + ':/config')
        mounts, devices = case_data_mounts(args, engine, prefix, owner)
        record['data_devices'] = devices
        engine.call('run', '--rm', '--network', 'none', '--label', owner, *engine.limits.arguments(3), *mounts[3], '--entrypoint', 'chown', args.image, '10001:10001', '/data')
        store = engine.call('run', '-d', '--name', prefix + '-store', '--label', owner, '--network', network, '--network-alias', 'rustfs', *engine.limits.arguments(3),
                            '-p', '127.0.0.1::9000', *mounts[3], '-e', 'RUSTFS_ACCESS_KEY', '-e', 'RUSTFS_SECRET_KEY', '-e', 'RUSTFS_CONSOLE_ENABLE=false', RUSTFS, '/data')
        owned.append((store, 3, None))
        record['store'] = store
        store_state = engine.owned(store, run_id, 3)
        store_image = store_state['image']
        owned[-1] = (store, 3, store_image)
        endpoint = f'http://127.0.0.1:{port(store_state, 9000)}'
        wait_store_ready(endpoint)
        bucket = 'pc-' + run_id + '-' + stem
        record['store_probe'] = probe(endpoint, bucket, engine.env['RUSTFS_ACCESS_KEY'], engine.env['RUSTFS_SECRET_KEY'])
        if args.store_requests:
            # Counts only what the cluster sends from here on; the probe above came first.
            capture = engine.call('run', '-d', '--name', prefix + '-requests', '--label', owner,
                                  '--network', 'container:' + store, '--cap-add', 'NET_RAW', '--cap-add', 'NET_ADMIN',
                                  *engine.limits.arguments(5), store_requests.CAPTURE_IMAGE, *store_requests.COMMAND)
            record['store_request_counter'] = capture
        common = ['-e', 'AWS_ACCESS_KEY_ID', '-e', 'AWS_SECRET_ACCESS_KEY', '-e', 'CELLULE_PERF_TOKEN',
                  '-e', f'CELLULE_PERF_PRIMITIVE={family}', '-e', f'CELLULE_PERF_DURABILITY={mode}', '-e', f'CELLULE_PERF_BUCKET={bucket}',
                  '-e', f'RAFT_NETWORK_PREFIX={network_prefix}', '-e', f'CELLULE_PERF_ENTITIES={entities}',
                  '-v', config_volume + ':/config:ro']
        if mode.startswith('raft-'):
            common += ['-e', f"CELLULE_PERF_CELLS_PER_GROUP={layout['cells_per_group']}"]
            created = workflow_creations(family, args, entities)
            if created:
                # Each node sizes its groups for the instances the batches create.
                common += ['-e', f'CELLULE_PERF_WORKFLOW_INSTANCES={created}']
        trace = ['warn']
        if args.lease_trace:
            trace.extend(['cellule::actor::effects=info', 'store=debug'])
        if args.version_clock_trace:
            trace.append('cellule::raft::version_clock=debug')
        trace.extend(f'{target}=debug' for target in args.trace)
        if len(trace) > 1:
            common += ['-e', 'RUST_LOG=' + ','.join(trace)]
        if args.max_callbacks is not None and mode.startswith('raft-'):
            common += ['-e', f'CELLULE_PERF_MAX_CALLBACKS={args.max_callbacks}']
        if args.max_parallel_apply is not None and mode.startswith('raft-'):
            common += ['-e', f'CELLULE_PERF_MAX_PARALLEL_APPLY={args.max_parallel_apply}']
        if args.operation_deadline_ms is not None and mode.startswith('raft-'):
            common += ['-e', f'CELLULE_PERF_OPERATION_DEADLINE_MS={args.operation_deadline_ms}']
        if args.sql_workers is not None and mode.startswith('raft-'):
            common += ['-e', f'CELLULE_PERF_SQL_WORKERS={args.sql_workers}']
        if args.archive_reuse_bytes is not None and mode.startswith('raft-'):
            common += ['-e', f'CELLULE_PERF_ARCHIVE_REUSE_BYTES={args.archive_reuse_bytes}']
        if args.archive_background_interval_ms is not None:
            common += ['-e', f'CELLULE_PERF_ARCHIVE_BACKGROUND_INTERVAL_MS={args.archive_background_interval_ms}']
        if args.root_seal_interval_ms is not None:
            common += ['-e', f'CELLULE_PERF_ROOT_SEAL_INTERVAL_MS={args.root_seal_interval_ms}']
        if mode.startswith('raft-'):
            init = engine.call('create', '--name', prefix + '-init', '--label', owner, '--network', network, *engine.limits.arguments(0),
                               *mounts[0], *common, '-e', 'RAFT_INITIALIZE=1', '-e', 'RAFT_NODE=1', args.image)
            record['initialization'] = init
            engine.call('start', init)
            exit_code = int(engine.call('wait', init))
            init_log = engine.call('logs', init)
            (case_dir / 'initialization.log').write_text(init_log + '\n')
            record['initialization_exit_code'] = exit_code
            require(exit_code == 0, 'Raft namespace initialization failed')
        for i in range(1, 4):
            command = ['run', '-d', '--name', prefix + f'-node{i}', '--label', owner, '--network', network, '--ip', f'{network_prefix}.{i+10}',
                       *engine.limits.arguments(i-1), '-p', '127.0.0.1::8080', *mounts[i-1], *common]
            if mode.startswith('raft-'):
                command += ['-p', '127.0.0.1::8082', '-e', f'RAFT_NODE={i}', args.image]
            else:
                command += ['--entrypoint', '/usr/local/bin/cellule-perf-baseline', '-e', f'CELLULE_PERF_NODE=raft-node{i}',
                            '-e', 'CELLULE_PERF_PEER_KEY', '-e', 'CELLULE_PERF_DATA_DIR=/data', '-e', 'CELLULE_PERF_THREADS=1',
                            '-e', 'CELLULE_PERF_MAX_RESIDENT=128', '-e', 'CELLULE_PERF_MAX_CACHED_ROUTES=256', '-e', 'CELLULE_PERF_MAX_REQUESTS=128',
                            args.image, '--bucket', bucket, '--endpoint', 'http://rustfs:9000', '--region', 'us-east-1', '--listen', '0.0.0.0:8080',
                            '--internal-listen', '0.0.0.0:8081', '--advertise', f'{network_prefix}.{i+10}:8081']
            node = engine.call(*command)
            owned.append((node, i-1, args.image))
            record['nodes'].append(node)
        states = [engine.owned(node, run_id, i, args.image) for i, node in enumerate(record['nodes'])]
        require(len({state['state']['Pid'] for state in states}) == 3 and all(state['state']['Running'] for state in states), 'three distinct running node processes required')
        record['topology_start'] = states
        bases = [f'http://127.0.0.1:{port(state, 8082)}' for state in states] if mode.startswith('raft-') else []
        # Enrollment is sequential within a group; allow one second per cell.
        deadline = time.monotonic() + 240 + (layout['cells'] if mode.startswith('raft-') else 0)
        while True:
            # A stopped node, store or restart fails at once, not at the deadline.
            for node, cpu, image in owned:
                state = engine.owned(node, run_id, cpu, image)
                if not (state['state']['Running'] and state['restarts'] == 0):
                    raise RuntimeError('node/store stopped during startup')
            try:
                if bases:
                    observations = [request(base + '/state', token) for base in bases]
                    leaders = serving_leaders(observations, family, layout, args.archive_background_interval_ms)
                    balanced = True
                    for ordinal, leader in enumerate(leaders):
                        if leader != ordinal % 3 + 1:
                            balanced = False
                            request(bases[leader-1] + f'/balance/{ordinal}', token, 'POST')
                    if not balanced:
                        time.sleep(.25)
                        continue
                    record['raft_start'] = observations
                else:
                    for state in states:
                        query = urllib.request.Request(f'http://127.0.0.1:{port(state,8080)}/ready', data=b'{}', headers={'authorization':'Bearer '+token,'content-type':'application/json'})
                        with urllib.request.urlopen(query, timeout=7) as response:
                            require(json.load(response) == {'family': family, 'entities':entities}, 'readiness mismatch')
                break
            except Exception as error:
                if time.monotonic() > deadline:
                    raise RuntimeError(f'bounded topology readiness failed: {error}') from None
                time.sleep(1)
        record['status'] = 'RUNNING'
        checkpoint()
        print(json.dumps({'case':stem,'event':'ready','nodes':3,'node_cpu':engine.limits.node_cpus,
                          'node_memory_gib':engine.limits.node_memory_gib}), flush=True)
        load = engine.call('run', '-d', '--name', prefix + '-load', '--label', owner, '--network', network, *engine.limits.arguments(4),
                           '-v', config_volume + ':/config:ro', '--entrypoint', 'python3', args.image, '/usr/local/bin/primitive_load.py',
                           '--family', family, '--case', run_id, '--hosts', *[f'{network_prefix}.{i+10}:8080' for i in range(1,4)],
                           *(['--admin-hosts', *[f'{network_prefix}.{i+10}:8082' for i in range(1,4)]] if bases else []),
                           '--seconds', str(args.seconds), '--warmup', str(args.warmup), '--repetitions', str(args.repetitions),
                           '--concurrency', *map(str, args.concurrency), '--entities', str(entities),
                           *(['--raft-write-metrics'] if args.raft_write_metrics else []),
                           *(['--continue-after-failure'] if args.continue_after_failure else []))
        owned.append((load, 4, args.image))
        record['load'] = load
        started = time.monotonic()
        max_seconds = 300 + entities + args.repetitions * len(args.concurrency) * ((2 if family != 'queue' else 1) * args.seconds + args.warmup + 300
                                                                                    + (120 + entities if family == 'cell' else 0)
                                                                                    + (120 + entities if family == 'workflow' else 0)
                                                                                    + (args.seconds + 60 if family in ('sql', 'kv') else 0)
                                                                                    + (4 * CONVERGENCE_SECONDS if bases else 0))
        while engine.owned(load, run_id, 4, args.image)['state']['Running']:
            require(time.monotonic() - started < max_seconds, 'bounded load controller expired')
            sample = {'elapsed_seconds': time.monotonic() - started,
                      'observed_unix_ms': time.time_ns() // 1_000_000,
                      'containers': {}, 'terminal': {}}
            for container, cpu, image in owned:
                cgroup, terminal = sample_container(engine, container, run_id, cpu, image, load)
                if cgroup is not None:
                    sample['containers'][container] = cgroup
                if terminal is not None:
                    sample['terminal'][container] = terminal
            record['resources'].append(sample)
            with (case_dir / 'resource-samples.jsonl').open('a') as samples:
                samples.write(json.dumps(sample,separators=(',',':'))+'\n')
            time.sleep(2)
        record['load_state'] = engine.owned(load, run_id, 4, args.image)
        record['load_exit_code'] = int(engine.call('wait', load))
        log_path = case_dir / 'load.log'
        log_path.write_text(engine.call('logs', load) + '\n')
        rows = record_load_evidence(case_dir, record)
        record['correctness'] = correctness_summary(rows)
        record['elapsed_seconds'] = time.monotonic() - started
        if args.store_requests:
            attach_store_requests(engine, record, rows, case_dir)
        if bases:
            record['raft_end'] = [request(base + '/state', token) for base in bases]
        require(record['load_exit_code'] == 0 and not record['load_state']['state']['OOMKilled'], 'load process failed')
        validate_rows(rows, family, args, entities, raft=bool(bases))
        if args.raft_write_metrics:
            record['write_metrics'] = [summarize_write_metrics(row, layout['groups'])
                                       for row in rows if row['phase'] == 'write']
        require(record['resources'] and all(cgroup['memory.events'].get('oom',0) == cgroup['memory.events'].get('oom_kill',0) == 0
                                          for sample in record['resources'] for cgroup in sample['containers'].values()), 'missing samples or cgroup OOM')
        record['status'] = 'PASSED'
    except BaseException as error:
        record.update(status='FAILED', error=str(error))
        if isinstance(error, Exception) and bases and 'raft_end' not in record:
            record['raft_failure'] = capture_raft_failure(bases, token)
        if not isinstance(error, Exception):
            raise
    finally:
        # Stop and retain the exact owned containers/volumes, including failures.
        # Never delete another experiment or treat a failed run as a zero rate.
        record['containers'] = []
        if record.get('store_request_counter') and 'store_requests' not in record:
            try:
                engine.call('rm', '-f', record['store_request_counter'])
            except Exception as error:
                record.update(status='FAILED', cleanup_error=str(error))
        for container, cpu, image in reversed(owned):
            try:
                state = engine.owned(container, run_id, cpu, image)
                if state['state']['Running']:
                    engine.call('stop', '--time', '45', container)
                final = engine.owned(container, run_id, cpu, image)
                record['containers'].append(final)
                log_path = (case_dir / (('node' + str(cpu+1)) if cpu < 3 else ('store' if cpu == 3 else 'load'))).with_suffix('.log')
                log_path.write_text(engine.call('logs', container) + '\n')
                if container == record.get('load'):
                    record['load_state'] = final
                    record['load_exit_code'] = final['state']['ExitCode']
                    recovered = not (case_dir / 'windows.json').exists()
                    record['correctness'] = correctness_summary(record_load_evidence(case_dir, record))
                    if recovered:
                        record['window_index_recovered_after_failure'] = True
                if final['state']['OOMKilled'] or final['restarts'] != 0 or final['state']['ExitCode'] != 0:
                    record.update(status='FAILED', shutdown_error='nonzero container exit, restart or OOM retained')
            except Exception as error:
                record.update(status='FAILED', cleanup_error=str(error))
        if record.get('network'):
            # Disconnect stopped members before releasing this case's subnet.
            # Retained node volumes and container identities remain inspectable.
            try:
                engine.call('network', 'rm', record['network'])
            except Exception:
                record['network_retained'] = True
        checkpoint()
        print(json.dumps({'case':stem,'status':record['status'],'windows':len(record.get('windows',[])), 'error':record.get('error')}), flush=True)


def run(args):
    require(args.context.startswith('colima-cellule-multi-raft'), 'use the owned Cellule Colima profile')
    require(args.image.startswith('sha256:') and len(args.image) == 71, 'immutable image ID required')
    require(not args.output.exists(), 'provide a new output directory')
    require(1 <= args.seconds <= 120 and 1 <= args.warmup <= 30 and 1 <= args.repetitions <= 5, 'invalid timing')
    require(args.concurrency and len(set(args.concurrency)) == len(args.concurrency) and all(1 <= c <= MAX_CONCURRENCY for c in args.concurrency), 'invalid concurrency')
    require(not (args.lease_trace or args.version_clock_trace or args.trace) or all(mode.startswith('raft-') for mode in args.modes),
            'Raft tracing requires only Raft modes')
    require(all(target.replace('::', '').replace('_', '').isalnum() for target in args.trace), 'invalid trace target')
    require(args.max_callbacks is None or 1 <= args.max_callbacks <= 7, 'invalid Raft callback slots')
    require(args.sql_workers is None or 1 <= args.sql_workers <= 4, 'invalid Raft SQL workers')
    require(args.archive_reuse_bytes is None or 0 <= args.archive_reuse_bytes <= GIB, 'invalid archive reuse bank')
    if args.root_seal_interval_ms is not None:
        require(1 <= args.root_seal_interval_ms <= 60_000, 'root seal interval must be 1-60000 ms')
        require(all(mode.startswith('raft-') for mode in args.modes), 'root seal interval requires only Raft modes')
    if args.archive_background_interval_ms is not None:
        require(10 <= args.archive_background_interval_ms <= 60_000, 'archive background interval must be 10-60000 ms')
        require(all(mode.startswith('raft-') for mode in args.modes), 'archive background interval requires only Raft modes')
    require_family_modes(args.families, args.modes)
    if args.data_mounts is not None:
        require(len(args.families) == len(args.modes) == 1, 'use a single case for explicit data mounts')
        for path in args.data_mounts:
            data_bind(path)
    require(not args.raft_write_metrics or (all(mode.startswith('raft-') for mode in args.modes)
                                            and all('write' in phases(family) for family in args.families)),
            'Raft write metrics require Raft write windows')
    require(args.entities is None or args.cells is None, 'choose --cells or --entities')
    if args.entities is None and args.cells is None:
        args.entities = DEFAULT_ENTITIES
    layouts = {family: population(family, args) for family in args.families}
    require(args.max_parallel_apply is None or all(1 <= args.max_parallel_apply <= layout['groups'] for layout in layouts.values()),
            'invalid Raft parallel apply')
    require(args.operation_deadline_ms is None or 250 <= args.operation_deadline_ms <= 5000, 'invalid Raft operation deadline')
    args.output = args.output.resolve()
    args.output.mkdir(mode=0o700)
    token, access, secret = secrets.token_hex(32), secrets.token_hex(10), secrets.token_hex(32)
    env = dict(os.environ, AWS_ACCESS_KEY_ID=access, AWS_SECRET_ACCESS_KEY=secret, RUSTFS_ACCESS_KEY=access,
               RUSTFS_SECRET_KEY=secret, CELLULE_PERF_TOKEN=token, CELLULE_PERF_PEER_KEY=base64.b64encode(bytes([19])*32).decode())
    limits = Limits(args.node_cpus, args.node_memory_gib, args.store_memory_gib)
    engine = Engine(args.context, env, limits)
    inputs = source_manifest()
    actual = parse_manifest(engine.call('run', '--rm', '--network', 'none', '--entrypoint', 'cat', args.image, '/usr/local/bin/raft-source.sha256'))
    require(actual == inputs, 'image compiler inputs differ from current checkout')
    info = json.loads(engine.call('info','--format','{"id":{{json .ID}},"cpus":{{.NCPU}},"memory":{{.MemTotal}}}'))
    # Nodes, store, load and the optional request counter, plus 1 GiB for the VM itself.
    slots = range(6 if args.store_requests else 5)
    require(info['cpus'] >= sum(map(limits.cpus, slots))
            and info['memory'] >= sum(map(limits.memory, slots)) + GIB,
            'VM cannot fit the explicit node/store/client resource envelope')
    require(not engine.call('ps', '-q', '--filter', 'label='+LABEL), 'another owned comparison is running')
    config = args.output / 'config'
    config.mkdir(mode=0o700)
    (config / 'token').write_text(token)
    for i in range(1,4):
        (config / f'process{i}').write_bytes(secrets.token_bytes(16))
    for name in ['ca.der','server.der','key.der']:
        shutil.copyfile(ROOT / 'crates/cellule/transport/tcp/fixtures' / name, config / name)
    for path in config.iterdir():
        path.chmod(0o600)
    (args.output / 'source.patch').write_bytes(subprocess.check_output(['git','diff','HEAD','--binary'],cwd=ROOT))
    save(args.output / 'source-inputs.json', inputs)
    report = {'format':1, 'run_id':secrets.token_hex(6),'status':'RUNNING','context':args.context,'engine':info,
              'image':args.image,'source_revision':subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip(),
              'source_inputs_sha256':input_digest(inputs),'cases':[],
              'purpose':'diagnostic' if args.continue_after_failure else
                        'measurement' if args.seconds>=30 and args.repetitions>=2 else 'smoke',
              'profile':{'node_count':3,'voters_per_raft_group':3,'resources':{'node_cpu':limits.node_cpus,'node_memory_bytes':limits.memory(0),'store_cpu':1,
                          'store_memory_bytes':limits.memory(3),'load_cpu':1,'load_memory_bytes':2*GIB,'extra_swap_bytes':0,
                          'cpu_sets':{'nodes':[limits.cpuset(i) for i in range(3)],'store':limits.cpuset(3),'load':limits.cpuset(4),
                                      **({'store_request_counter':limits.cpuset(5)} if args.store_requests else {})}},
                         'store_requests':args.store_requests,'populations':layouts,
                         'cells_per_group':args.cells_per_group,
                         'payload_bytes':256,'queue_batch_messages':8,'actor_operation_ms':5000,'actor_lease_ms':5000,
                         'lease_trace':args.lease_trace,'version_clock_trace':args.version_clock_trace,
                         'trace_targets':args.trace,
                         'raft_write_metrics':args.raft_write_metrics,
                         'raft_max_callbacks':args.max_callbacks,
                         'raft_max_parallel_apply':args.max_parallel_apply,
                         'raft_operation_deadline_ms':args.operation_deadline_ms,
                         'raft_sql_workers':args.sql_workers,
                         'raft_archive_reuse_bytes':args.archive_reuse_bytes,
                         'raft_archive_background_interval_ms':args.archive_background_interval_ms,
                         'raft_root_seal_interval_ms':args.root_seal_interval_ms,
                         'continue_after_failure':args.continue_after_failure,
                         'seconds':args.seconds,'warmup_seconds':args.warmup,'repetitions':args.repetitions,'concurrency':args.concurrency},
              'compiler':engine.call('run','--rm','--network','none','--entrypoint','cat',args.image,'/usr/local/bin/raft-rustc.txt'),
              'binary_digests':engine.call('run','--rm','--network','none','--entrypoint','cat',args.image,'/usr/local/bin/executables.sha256'),
              'limitations':['One Colima VM and one local RustFS per case; no independent failure-domain or cloud-S3 qualification.',
                             'Closed-loop completion latency; queue latency is batch enqueue acknowledgement, with separate verified drain throughput.',
                             'Fleet acknowledges peer replication or a bucket proof; it is not strict Raft quorum.',
                             'Read consistency follows each public binding implementation; this does not certify equivalent read algorithms.',
                             'The existing production harness manifest budget is distinct from the failing single-process 1,024-page fixture.']}
    save(args.output / 'run.json',report)
    try:
        for family in args.families:
            for mode in args.modes:
                require(source_manifest() == inputs, 'source changed during frozen comparison')
                case(args,engine,report,family,mode,config,token)
        report['status'] = 'PASSED' if all(c['status']=='PASSED' for c in report['cases']) else 'FAILED'
    except BaseException as error:
        report.update(status='FAILED',error=str(error))
        raise
    finally:
        report['source_inputs_unchanged'] = source_manifest() == inputs
        report['engine_unchanged'] = json.loads(engine.call('info','--format','{"id":{{json .ID}},"cpus":{{.NCPU}},"memory":{{.MemTotal}}}')) == info
        if not report['source_inputs_unchanged'] or not report['engine_unchanged']:
            report['status']='FAILED'
        save(args.output/'run.json',report)
    require(report['status']=='PASSED','failed comparison results retained')


if __name__ == '__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--context',default='colima-cellule-multi-raft-6aff')
    parser.add_argument('--image',required=True)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--subnet',default='172.29.182.0/24')
    parser.add_argument('--families',nargs='+',choices=FAMILIES,default=DEFAULT_FAMILIES)
    parser.add_argument('--modes',nargs='+',choices=MODES,default=MODES)
    parser.add_argument('--seconds',type=int,default=30)
    parser.add_argument('--warmup',type=int,default=5)
    parser.add_argument('--repetitions',type=int,default=2)
    parser.add_argument('--node-cpus', type=int, choices=(1, 2), default=1, help='CPUs per node container (default 1)')
    parser.add_argument('--node-memory-gib', type=int, choices=(2, 3, 4), default=2,
                        help='memory per node container in GiB, with no swap (default 2)')
    parser.add_argument('--store-memory-gib', type=int, choices=range(2, 9), default=4, metavar='{2-8}',
                        help='memory of the RustFS container in GiB, with no swap (default 4)')
    parser.add_argument('--concurrency',nargs='+',type=int,default=[1,4,16],
                        help=f'clients in each window, 1-{MAX_CONCURRENCY} (default: 1 4 16)')
    parser.add_argument('--store-requests', action='store_true',
                        help='count the S3 requests that reach the store in each window, with a tcpdump sidecar')
    parser.add_argument('--data-mounts', nargs=4, metavar=('VOTER1', 'VOTER2', 'VOTER3', 'RUSTFS'),
                        help='four empty Docker-host directories on distinct block devices for a single case')
    parser.add_argument('--raft-write-metrics', action='store_true',
                        help='record each voter’s root settlement, syncs and retained entries for write windows')
    parser.add_argument('--lease-trace',action='store_true',help='record existing Raft node-lease attempt and store-request traces')
    parser.add_argument('--version-clock-trace', action='store_true', help='record signed time bounds on Raft cell version refusals')
    parser.add_argument('--trace', action='append', default=[], metavar='TARGET',
                        help='also record debug events for this tracing target on Raft nodes (repeatable)')
    parser.add_argument('--max-callbacks', type=int, help='override Raft native-callback slots per node (default: the controller default of 2)')
    parser.add_argument('--max-parallel-apply', type=int, help='override concurrent group applies per Raft node (default: every group)')
    parser.add_argument('--operation-deadline-ms', type=int, help='override the Raft nodes\' actor operation deadline, 250-5000 ms (default: 5000)')
    parser.add_argument('--sql-workers', type=int, help='override Raft SQL worker threads per node, 1-4 (default: one)')
    parser.add_argument('--archive-reuse-bytes', type=int,
                        help='size the Raft nodes\' verified archive object reuse bank in bytes, at most 1 GiB; '
                             '0 downloads every object for every verification (default: the node default)')
    parser.add_argument('--archive-background-interval-ms', type=int,
                        help='minimum interval between quiet archive turns for the same Raft group, 10-60000 ms '
                             '(default: the library default, 10000). A new S3 cohort can bypass one delay.')
    parser.add_argument('--root-seal-interval-ms', type=int,
                        help='store the files of applied Raft entries at most this often, 1-60000 ms '
                             '(default: the library default)')
    parser.add_argument('--continue-after-failure', action='store_true',
                        help='diagnostic: keep running later windows after one fails; the case still fails')
    parser.add_argument('--entities', type=int, help=f'service identities per family (default {DEFAULT_ENTITIES}); Queue adds a dead-letter cell each')
    parser.add_argument('--cells', type=int, help='logical Raft cells per case; Queue uses half as many queues plus their dead letters')
    parser.add_argument('--cells-per-group', type=int, help=f'RF3 group width, 1-{MAX_CELLS_PER_GROUP} (default: three groups)')
    try:
        run(parser.parse_args())
    except Exception as error:
        print(json.dumps({'status':'FAILED','error':str(error)}),flush=True)
        raise SystemExit(1)
