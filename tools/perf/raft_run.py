#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""MR-14 isolated local qualification runner; unavailable fault modes fail closed."""
import argparse
import collections
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import threading
import time
import urllib.error
import urllib.request

from raft_seed import recover_seed, seed_timeout
from raft import captured_node_limits, port_base, wait_for_placement
from raft_workload import DistributedLedger, Ledger, input_digest, model, run_load, reconcile, raft_position
from raft_metrics import phases, samples
from raft_faults import SlowFollower, fault_evidence, preflight_pause, validate_scenario
from store_faults import StorePause, is_store_fault
from workload_recovery import apply_resolutions, recover_commands
from raft_docker import BoundContainer, discover as discover_fault_engine
from raft_kernel import capture as capture_kernel, analyze as analyze_kernel
from raft_probe_http import ProbeHTTP
import raft_log_files
import raft_storage
from raft_history import indexes, record_offer
from raft_topology import check_arrivals, local_placement, members, verify_topology, verify_resources, verify_populations, verify_traffic, vm_requirements, node_flags, cgroup_matches
from run import create_bucket
from raft_groups import profile_layout, MAX_OCCUPANCY

ROOT = Path(__file__).resolve().parents[2]
RUSTFS = 'ghcr.io/rustfs/rustfs@sha256:bffcab0c9d647aab0055d1c69d340b202d0909966b385932d4ead1aeb7602858'
LABEL = 'io.cellar.mr14.run'


def require(condition, message):
    if not condition:
        raise ValueError(message)


def decode_json(text):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            require(key not in result, f'duplicate JSON key: {key}')
            result[key] = value
        return result
    return json.loads(text, object_pairs_hook=unique,
                      parse_constant=lambda value: (_ for _ in ()).throw(ValueError(f'invalid number: {value}')))


def read_json(path):
    return decode_json(Path(path).read_text())


def verify_workspace_settings(rows, report):
    if not any(key in report for key in ('workspace_slots', 'reuse_cell_writers', 'workspace_limit')):
        return
    slots, reuse = report.get('workspace_slots'), report.get('reuse_cell_writers')
    require(type(slots) is int and 1 <= slots <= 16 and type(reuse) is bool, 'invalid workspace settings')
    for row in rows:
        resource = row['sample']['resources']
        if 'warm_writers' in report:
            actual = resource.get('warm_writers')
            require(type(actual) is int and actual == report['warm_writers'], 'warm writer budget differs from node')
        if 'workspace_limit' in report:
            actual = (resource.get('serving_images', {}).get('extents') or {}).get('max_workspaces')
            limit = report['workspace_limit']
            require(type(limit) is int and 1 <= limit <= 256 and type(actual) is int and actual == limit,
                    'workspace concurrency differs from serving inventory')
        require(type(resource.get('workspace_slots')) is int and resource['workspace_slots'] == slots
                and resource.get('reuse_cell_writers') is reuse, 'workspace settings differ from node')


def check_replica(cell, node, expected, code, reply):
    # Never include tokens, user state or untrusted error text in a report.
    scope = f'replica cell={cell} voter={node}'
    if code != 200:
        message = str(reply.get('error', '')) if isinstance(reply, dict) else ''
        kind = next((key for key in ('Deadline', 'Timeout', 'Overloaded', 'Unavailable', 'NotReady', 'Closed')
                     if key in message), 'unclassified')
        raise ValueError(f'{scope} HTTP {code} ({kind})')
    require(reply.get('served_by') == node, f'{scope} wrong serving voter')
    require(reply.get('state') == expected['state'], f'{scope} state mismatch')
    index = reply.get('index')
    require(type(index) is int and index >= expected['index'], f'{scope} behind required index {expected["index"]}')


def audit_replicas(root, state, voters, send, report):
    """Keep a timing-only prefix even when a pinned read fails. Never retry."""
    replicas = []
    with (root / 'replica-timings.jsonl').open('x') as journal:
        for cell, expected in state.items():
            for node in voters(cell):
                started = time.monotonic()
                code = None
                verified = False
                try:
                    code, reply = send(cell, 'query', {'consistency': 'at-least'},
                                       {'min_version': expected['version_token']}, member=node - 1)
                    check_replica(cell, node, expected, code, reply)
                    verified = True
                finally:
                    timing = {'cell': cell, 'node': node, 'code': code, 'started': started,
                              'seconds': time.monotonic() - started}
                    if not verified:
                        report['replica_failure'] = dict(timing, verified=len(replicas))
                    journal.write(json.dumps(dict(timing, verified=verified)) + '\n')
                replicas.append({'cell': cell, 'node': node, 'response': reply})
    return replicas


def drain_archive(profile, phase, layout, state, probe, progress):
    """Poll the largest acknowledgement in each group, then audit every cell."""
    began = time.monotonic()
    require(len(state) == layout.total, 'incomplete archive targets')
    targets = {}
    for cell in range(layout.total):
        ordinal = layout.group(cell)['ordinal']
        targets[ordinal] = max(targets.get(ordinal, (-1, -1)), (state[cell]['index'], cell))

    def covered(cell, response):
        code, item = response
        expected = layout.group(cell)
        return (code == 200 and item.get('cell') == cell and item.get('group') == expected['group']
                and item.get('group_incarnation') == expected['incarnation']
                and type(item.get('archived')) is int and item['archived'] >= state[cell]['index'])

    while True:
        groups = []
        for ordinal, (target, cell) in sorted(targets.items()):
            code, item = response = probe(cell)
            row = {'ordinal': ordinal, 'cell': cell, 'target': target, 'code': code, 'covered': covered(cell, response)}
            if code == 200:
                row.update({key: item.get(key) for key in ('committed', 'applied', 'archived', 'role')})
                archive = item.get('archive') or {}
                row.update(attempts=archive.get('attempts'), stopped=archive.get('stopped'),
                           failed=archive.get('error') is not None)
            groups.append(row)
        elapsed = time.monotonic() - began
        print(json.dumps({'phase': phase, 'seconds': elapsed, 'groups': groups}), file=progress, flush=True)
        check_archive_elapsed(profile, elapsed)
        if all(row['covered'] for row in groups):
            observations = [probe(cell) for cell in range(layout.total)]
            elapsed = time.monotonic() - began
            check_archive_elapsed(profile, elapsed)
            if all(covered(cell, response) for cell, response in enumerate(observations)):
                return observations, elapsed
        time.sleep(.5)


def check_archive_elapsed(profile, elapsed):
    require(type(elapsed) in (int, float) and 0 <= elapsed <= profile['slo']['max_archive_lag_seconds'],
            'archive drain exceeded declared SLO or lacks timing evidence')


def validate_profile(profile):
    required = {'topology', 'cells', 'database_bytes', 'write_bytes', 'read_fraction', 'read_consistency',
                'skew', 'arrival', 'timing', 'durability', 'resources', 'tick_ms', 'seed', 'slo', 'qualification'}
    require(required <= set(profile) <= required | {'payload_pattern', 'image_mode', 'cell_schedule', 'max_payload_bytes', 'sustained', 'sql_workers'}, 'missing or unknown workload fields')
    require(profile.get('image_mode', 'extents') in ('extents', 'materialized'), 'invalid image mode')
    require(profile.get('payload_pattern', 'repeated') in ('repeated', 'random_ascii'), 'invalid payload pattern')
    def integer(value, minimum, maximum, name):
        require(type(value) is int and minimum <= value <= maximum, f'invalid {name}')
    def number(value, minimum, maximum, name):
        require(type(value) in (int, float) and math.isfinite(value) and minimum <= value <= maximum, f'invalid {name}')
    def fields(value, expected, name):
        require(isinstance(value, dict) and set(value) == set(expected.split()), f'invalid {name} fields')
    fields(profile['topology'], 'nodes voters failure_domains', 'topology')
    for key, value in profile['topology'].items():
        integer(value, 1, 1000, key)
    require(profile['topology']['voters'] <= profile['topology']['nodes'], 'voters exceed nodes')
    fields(profile['cells'], 'total active per_group', 'cells')
    integer(profile['cells']['total'], 1, 1000000, 'total cells')
    integer(profile['cells']['active'], 1, profile['cells']['total'], 'active cells')
    integer(profile['cells']['per_group'], 1, MAX_OCCUPANCY, 'cells per group')
    for name, maximum in [('database_bytes', 8 * 1024**2), ('write_bytes', 64 * 1024)]:
        require(isinstance(profile[name], list) and 1 <= len(profile[name]) <= 32, f'invalid {name} distribution')
        for value in profile[name]:
            integer(value, 0, maximum, name)
    number(profile['read_fraction'], 0, 1, 'read fraction')
    require(profile['read_consistency'] in ('stale', 'at-least', 'linearizable'), 'invalid read consistency')
    require(profile['durability'] in ('quorum', 's3'), 'invalid durability')
    fields(profile['skew'], 'hot_fraction hot_probability', 'skew')
    for value in profile['skew'].values():
        number(value, 0, 1, 'skew')
    if 'cell_schedule' in profile:
        require(profile['cell_schedule'] == 'balanced' and not any(profile['skew'].values())
                and profile['cells']['active'] == profile['cells']['total']
                and profile['cells']['total'] % profile['cells']['per_group'] == 0
                and profile['read_fraction'] == .5, 'balanced traffic requires full groups, all cells active, no skew and half reads')
    if 'max_payload_bytes' in profile:
        require(profile.get('cell_schedule') == 'balanced' and type(profile['max_payload_bytes']) is int
                and profile['max_payload_bytes'] == 1024 * 1024, 'unsupported local delta limit')
    fields(profile['arrival'], 'rate_per_second max_inflight max_lateness_ms', 'arrival')
    number(profile['arrival']['rate_per_second'], 0, 100000, 'offered rate')
    integer(profile['arrival']['max_inflight'], 1, 256, 'inflight limit')
    integer(profile['arrival']['max_lateness_ms'], 1, 60000, 'lateness')
    fields(profile['timing'], 'warmup_seconds measurement_seconds soak_seconds request_timeout_ms retry_window_ms startup_seconds', 'timing')
    for name, value in profile['timing'].items():
        integer(value, 0 if name in ('warmup_seconds', 'soak_seconds') else 1, 86400000, name)
    require(profile['timing']['request_timeout_ms'] == 5000, 'native workload timeout is 5000ms')
    require(profile['timing']['retry_window_ms'] > profile['timing']['request_timeout_ms'], 'retry deadline must cover request timeout')
    fields(profile['resources'], 'node_cpus node_memory_bytes node_swap_bytes store_cpus store_memory_bytes', 'resources')
    resources = profile['resources']
    require(all(type(v) is int for v in resources.values())
            and (resources['node_cpus'], resources['node_memory_bytes']) in ((1, 3 * 1024**3), (2, 4 * 1024**3))
            and resources['store_cpus'] == 2 and resources['store_memory_bytes'] == 4 * 1024**3
            and resources['node_swap_bytes'] == 0, 'unsupported local resource profile')
    if 'sql_workers' in profile:
        integer(profile['sql_workers'], 1, 16, 'SQL workers')
    integer(profile['tick_ms'], 1, 60000, 'tick interval')
    integer(profile['seed'], 0, 2**32-1, 'seed')
    fields(profile['slo'], 'p99_ms max_error_fraction min_completed_per_second max_archive_lag_seconds max_recovery_seconds memory_headroom_fraction', 'SLO')
    for name, value in profile['slo'].items():
        number(value, 0, 1 if name.endswith('_fraction') else 86400000, name)
    if 'sustained' in profile:
        check_arrivals(profile)
    return profile


def checkpoint_capacity(layout, sizes):
    """Necessary bounds only. SQLite pages, metadata and extent splits add work."""
    # Match raft_limits.rs and the default CellGroupArchiveLimits. The reference
    # workload keeps the seeded padding BLOB in every cell, even after mutation.
    chunk = 64 * 1024
    max_bytes, max_fragments = 256 * 1024**2, 4096
    # Each group has one header and each cell a separate manifest page.
    byte_counts = [1 + group['cells'] for group in layout.groups]
    fragments = byte_counts.copy()
    for cell, group in enumerate(layout.assignment):
        size = sizes[cell % len(sizes)]
        byte_counts[group] += size
        fragments[group] += (size + chunk - 1) // chunk
    rejected = sum(n > max_bytes or f > max_fragments for n, f in zip(byte_counts, fragments))
    return {'max_bytes': max_bytes, 'max_fragments': max_fragments, 'fragment_bytes': chunk,
            'peak_minimum_bytes': max(byte_counts), 'peak_minimum_fragments': max(fragments),
            'groups_known_too_large': rejected}


def capacity(profile):
    require(profile['topology']['voters'] == 3, 'shared-group planner requires RF3')
    layout = profile_layout(profile)
    total = len(layout.groups) * profile['topology']['voters']
    per_node = math.ceil(total / profile['topology']['nodes'])
    planned_peak = max(node['replica_groups'] for node in layout.placement(profile['topology']['nodes']))
    return {'logical_cells': layout.total, 'physical_groups': len(layout.groups), 'cells_per_group': layout.occupancy,
            'checkpoint': checkpoint_capacity(layout, profile['database_bytes']),
            'total_cell_replicas': layout.total * profile['topology']['voters'],
            'total_voter_replicas': total, 'average_replicas_per_node': total / profile['topology']['nodes'],
            'minimum_peak_replicas_per_node': per_node, 'planned_peak_replicas_per_node': planned_peak,
            'host_group_limit': 4096, 'minimum_peak_with_20_percent_repair_reserve': math.ceil(per_node * 1.2),
            'host_bound_admits_balanced_placement': planned_peak <= 4096, 'density_qualified': False}


def check_capacity(profile):
    plan = capacity(profile)
    require(plan['host_bound_admits_balanced_placement'], 'profile exceeds current host group bound')
    require(not plan['checkpoint']['groups_known_too_large'],
            'seed exceeds group checkpoint bounds; inspect --capacity-only')
    return plan


def source_manifest(root=ROOT):
    files = [root / 'Cargo.toml', root / 'Cargo.lock']
    for folder in ('crates', 'vendor', 'examples', 'tools'):
        files.extend(p for p in (root / folder).rglob('*') if p.is_file()
                     and not set(p.relative_to(root).parts) & {'.git', '.cellar', 'node_modules', '__pycache__'}
                     and p.name != '.DS_Store' and p.suffix != '.pyc')
    return {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(files)}


def parse_manifest(text):
    result = {}
    for line in text.splitlines():
        digest, path = line.split('  ', 1)
        require(re.fullmatch('[0-9a-f]{64}', digest) and path not in result, 'invalid image source manifest')
        result[path] = digest
    require(bool(result), 'empty image source manifest')
    return result


def verify_image(image, docker, expected=None, *, binary_name='cellar-perf-raft'):
    require(re.fullmatch(r'(sha256:[0-9a-f]{64}|[^\s]+@sha256:[0-9a-f]{64})', image), 'provide an immutable image digest, not a tag')
    profiles = {'cellar-perf-raft': 'lab', 'cellar-perf-baseline': 'lab', 'cellar-perf-cell-group': None}
    require(binary_name in profiles, 'unsupported benchmark executable')
    identifier = docker('image', 'inspect', image, '--format', '{{.Id}}')
    actual = parse_manifest(docker('run', '--rm', '--network', 'none', '--entrypoint', 'cat', image, '/usr/local/bin/raft-source.sha256'))
    require(actual == (source_manifest() if expected is None else expected), 'stale image: compiled source manifest differs from this checkout')
    binary = docker('run', '--rm', '--network', 'none', '--entrypoint', 'sha256sum', image, '/usr/local/bin/' + binary_name).split()[0]
    require(re.fullmatch('[0-9a-f]{64}', binary), 'invalid executable digest')
    profile = profiles[binary_name]
    if profile is None:
        # The cell-group image records its exact Cargo command; derive the profile from it.
        command = docker('run', '--rm', '--network', 'none', '--entrypoint', 'cat', image,
                         '/usr/local/bin/raft-build-command.txt')
        profile = 'lab' if ' --profile lab ' in f' {command} ' else 'dev-debug0'
    return {'image_id': identifier, 'binary_sha256': binary,
            'source_manifest_sha256': input_digest(actual), 'build_profile': profile}


QUORUM_OPTION_DEFAULTS = {'lease_reads': False, 'group_commit_linger_us': 0, 'group_commit_min_writers': 3,
                          'warm_readers': 0, 'root_seal_interval_ms': 0, 'consensus_lanes': 1}


def quorum_options(args):
    """Opt-in Quorum roadmap mechanisms. The defaults leave every node unchanged."""
    options = {key: getattr(args, key, default) for key, default in QUORUM_OPTION_DEFAULTS.items()}
    require(type(options['lease_reads']) is bool
            and type(options['group_commit_linger_us']) is int and 0 <= options['group_commit_linger_us'] <= 100000
            and type(options['group_commit_min_writers']) is int and 2 <= options['group_commit_min_writers'] <= 32768
            and type(options['warm_readers']) is int and 0 <= options['warm_readers'] <= 1024
            and type(options['root_seal_interval_ms']) is int
            and 0 <= options['root_seal_interval_ms'] <= 60000
            and type(options['consensus_lanes']) is int and 1 <= options['consensus_lanes'] <= 16,
            'invalid Quorum roadmap options')
    env = ['-e', 'RAFT_LEASE_READS=1'] if options['lease_reads'] else []
    if options['group_commit_linger_us']:
        env.extend(['-e', f"RAFT_GROUP_COMMIT_LINGER_US={options['group_commit_linger_us']}",
                    '-e', f"RAFT_GROUP_COMMIT_MIN_WRITERS={options['group_commit_min_writers']}"])
    if options['warm_readers']:
        env.extend(['-e', f"RAFT_WARM_READERS={options['warm_readers']}"])
    if options['root_seal_interval_ms']:
        env.extend(['-e', f"RAFT_ROOT_SEAL_INTERVAL_MS={options['root_seal_interval_ms']}"])
    if options['consensus_lanes'] != 1:
        env.extend(['-e', f"RAFT_CONSENSUS_LANES={options['consensus_lanes']}"])
    return options, env


def matched_comparison(left, right):
    require(left.get('reuse_load_http', False) == right.get('reuse_load_http', False),
            'unmatched benchmark HTTP connection reuse')
    for key in ('durability_contract', 'hardware', 'workload_contract', 'build_profile'):
        require(key in left and key in right and left[key] == right[key], f'unmatched benchmark {key}')
    require(left.get('reconciled') is True and right.get('reconciled') is True, 'unreconciled benchmark')
    require(left['completed_per_second'] > 0 and right['completed_per_second'] > 0, 'empty benchmark')
    return {'matched_contract': True, 'throughput_ratio': right['completed_per_second'] / left['completed_per_second']}


def reference_read_headers(consistency, minimum=None):
    headers = {'x-read-consistency': consistency}
    if consistency == 'at-least':
        require(isinstance(minimum, str) and bool(minimum), 'at-least read requires a minimum version')
        headers['x-min-version'] = minimum
    return headers


def voter_read_headers(consistency, minimum, voter, *, audit=False):
    """Select the actual voter, not just the HTTP ingress."""
    headers = reference_read_headers(consistency, minimum)
    if audit or consistency != 'linearizable':
        headers['x-query-members'] = str(voter)
        # A member plan otherwise defaults to a 250 ms attempt. Keep that
        # for pinned verification. Load requests retain their single 5 s
        # invocation budget, including waiting for the minimum version.
        if not audit:
            headers['x-query-attempt-ms'] = '5000'
    return headers


class LoadHTTP:
    """Exclusive connections for one joined load phase. Never replay a send."""

    def __init__(self, bases, limit):
        self.lock = threading.Lock()
        self.idle = {base: [] for base in bases}
        self.limit = limit
        self.opened = self.reused = 0

    def exchange(self, base, path, req, timeout):
        with self.lock:
            pool = self.idle[base]
            if pool:
                connection = pool.pop()
                self.reused += 1
            else:
                connection = http.client.HTTPConnection(req.host, timeout=timeout)
                self.opened += 1
        try:
            connection.request(req.get_method(), path, req.data, dict(req.header_items()))
            with connection.getresponse() as response:
                raw = response.read()
                status = response.status
                require(status == 200 or status >= 400, 'unexpected workload HTTP status')
                keep = not response.will_close and connection.sock is not None
            try:
                reply = json.loads(raw.decode())
            except ValueError:
                if status < 400:
                    raise
                reply = {'error': raw.decode(), 'ambiguous': req.get_method() == 'POST'}
            if keep:
                with self.lock:
                    if len(pool) < self.limit:
                        pool.append(connection)
                        connection = None
            return status, reply
        finally:
            if connection is not None:
                connection.close()

    def close(self):
        # run_load joins all workers, even after an exception.
        for pool in self.idle.values():
            while pool:
                pool.pop().close()
        return {'opened': self.opened, 'reused': self.reused}


def request(base, path, token, *, method='GET', body=None, headers=None, timeout=6, http_trace=None, http_client=None, load_http=None):
    wire = None if body is None else json.dumps(body, sort_keys=True, separators=(',', ':')).encode()
    req = urllib.request.Request(base + path, data=wire, method=method,
        headers={'Authorization': 'Bearer ' + token, 'Content-Type': 'application/json', **(headers or {})})
    if load_http is not None:
        require(http_trace is None and http_client is None, 'load HTTP cannot serve timed probes')
        return load_http.exchange(base, path, req, timeout)
    require(http_trace is None or http_client is not None, 'missing probe HTTP client')
    def read(response):
        return response.read() if http_trace is None else http_trace.read(response)
    try:
        response = urllib.request.urlopen(req, timeout=timeout) if http_trace is None else http_client.open(req, timeout, http_trace)
        with response:
            return response.status, json.loads(read(response))
    except urllib.error.HTTPError as error:
        with error:
            raw = read(error).decode()
        try:
            raw = json.loads(raw)
        except ValueError:
            raw = {'error': raw, 'ambiguous': method == 'POST'}
        return error.code, raw


def summarize_ledger(path, phase, seconds, *, cells=None, deadline_ms=None, scheduled_window=None, sustained=False):
    require(seconds > 0 and (deadline_ms is None or deadline_ms > 0), 'invalid measurement window')
    if scheduled_window is not None:
        start, end = scheduled_window
        require(0 <= start < end <= seconds, 'invalid scheduled arrival interval')
        seconds = end - start
    invocations, samples, violations = {}, [], []
    by_operation = {'command': [], 'query': []}
    by_offered = {key: collections.Counter() for key in by_operation}
    terminal = {key: [] for key in by_operation}
    counts = collections.Counter()
    last_order = 0
    with indexes(path, sustained) as (seen, _, _), Path(path).open() as stream:
        for line in stream:
            event = json.loads(line)
            require(event['order'] == last_order + 1, 'ledger event order gap')
            last_order = event['order']
            if event.get('phase') != phase or (cells is not None and event['cell'] not in cells):
                continue
            if scheduled_window is not None and not start <= event['scheduled_seconds'] < end:
                continue
            key = event['id']
            if event['event'] in ('invoke', 'reject'):
                record_offer(seen, key)
                by_offered[event['operation']]['offered'] += 1
            offered = by_offered[event['operation']]
            if event['event'] == 'invoke':
                require(input_digest(event['input']) == event['input_sha256'], 'changed invocation payload')
                invocations[key] = event
                counts['submitted'] += 1
                offered['submitted'] += 1
            elif event['event'] == 'reject':
                counts['generator_rejected'] += 1
                offered['generator_rejected'] += 1
            elif event['event'] == 'complete':
                require(key in invocations, 'completion without invocation')
                invocation = invocations.pop(key)
                require(event['operation'] == invocation['operation'] and event['cell'] == invocation['cell'], 'completion identity mismatch')
                counts[event['outcome']] += 1
                offered[event['outcome']] += 1
                if event.get('timed_out'):
                    counts['timed_out'] += 1
                    offered['timed_out'] += 1
                if event.get('violation'):
                    violations.append(event['violation'])
                if event['outcome'] == 'completed':
                    require(event['status'] == 200, 'success without response')
                    samples.append(event['latency_ms'])
                    by_operation[event['operation']].append(event['latency_ms'])
                if deadline_ms is not None:
                    latency = event['latency_ms']
                    require(type(latency) in (int, float) and math.isfinite(latency) and latency >= 0,
                            'invalid schedule-to-completion latency')
                    terminal[event['operation']].append(latency)
                    if event['outcome'] == 'completed' and latency <= deadline_ms:
                        offered['on_time'] += 1
    require(not invocations, 'unfinished invocation ledger')
    require(not violations, 'reference-model violation')
    counts['offered'] = counts['submitted'] + counts['generator_rejected']
    require(counts['submitted'] == counts['completed'] + counts['rejected'] + counts['ambiguous'] + counts['failed'], 'outcome count mismatch')
    def quantiles(values):
        values.sort()
        return {q: values[min(len(values)-1, math.ceil(len(values)*fraction)-1)] if values else None
                for q, fraction in [('p50', .5), ('p95', .95), ('p99', .99), ('p99_9', .999)]}
    summary = {'counts': dict(counts), 'latency_ms': quantiles(samples), 'latency_by_operation_ms': {key: quantiles(values) for key, values in by_operation.items()}, 'completed_per_second': counts['completed'] / seconds,
            'offered_per_second': counts['offered'] / seconds,
            'error_fraction': (counts['offered'] - counts['completed']) / counts['offered'] if counts['offered'] else 1}
    if deadline_ms is not None:
        summary['deadline_ms'] = deadline_ms
        summary['by_operation'] = {
            key: {'counts': dict(outcomes), 'successful_samples': len(by_operation[key]),
                  'goodput_per_second': outcomes['on_time'] / seconds,
                  'deadline_miss_fraction': 1 - outcomes['on_time'] / outcomes['offered'] if outcomes['offered'] else None,
                  'latency_to_terminal_ms': quantiles(terminal[key])}
            for key, outcomes in by_offered.items()
        }
    return summary


def traffic_objectives(summary, profile, distribution):
    slo = profile['slo']
    if profile.get('cell_schedule') == 'balanced':
        require(distribution is not None, 'missing balanced traffic evidence')
        if profile.get('sustained'):
            minutes = distribution['completions_per_minute']
            if (len(minutes) != 30 or min(minutes) < 60 * slo['min_completed_per_second']
                    or any(summary['counts'].get(key, 0) for key in ('ambiguous', 'rejected', 'failed', 'timed_out'))):
                return False
            for op, p50, p99 in [('query', 10, 50), ('command', 30, 150)]:
                stats = distribution['by_operation'][op]
                buckets = stats['per_minute_by_planned_node']
                if (len(buckets) != 30 or any(len(row) != profile['topology']['nodes'] or sum(row) < 30000 for row in buckets)
                        or sum(map(sum, buckets)) != stats['in_window']
                        or stats['completed_cells'] != profile['cells']['active']
                        or stats['in_window'] * 100 < stats['offered'] * 99
                        or stats['latency_ms']['p50'] > p50 or stats['latency_ms']['p99'] > p99):
                    return False
        if (distribution['completed_cells'] != profile['cells']['active']
                or distribution['in_window_per_second'] < slo['min_completed_per_second']):
            return False
    return (summary['latency_ms']['p99'] is not None and summary['latency_ms']['p99'] <= slo['p99_ms']
            and summary['error_fraction'] <= slo['max_error_fraction']
            and summary['completed_per_second'] >= slo['min_completed_per_second'])


def observe_failed_seed(cell, bases, token, docker, nodes, run_id, layout):
    """Read-only diagnostics; never retry or change the failed command outcome."""
    replicas, kernel = [], []
    for member in members(cell, len(bases), layout):
        row = {'cell': cell, 'node': member, 'started_ns': time.monotonic_ns()}
        try:
            row['status'], row['response'] = request(bases[member - 1], f'/admin/{cell}', token, timeout=.5)
        except Exception as error:
            row['error_type'] = type(error).__name__
        row['finished_ns'] = time.monotonic_ns()
        replicas.append(row)
    for node in nodes:
        try:
            kernel.extend(capture_kernel(docker, [node], run_id))
        except Exception as error:
            kernel.append({'node': node, 'error_type': type(error).__name__})
    return {'replicas': replicas, 'kernel': kernel}


def startup_processes(docker, nodes, owner):
    template = ('{"owner":{{json (index .Config.Labels "' + LABEL + '")}},'
                '"running":{{json .State.Running}},"exit_code":{{json .State.ExitCode}}}')
    for node in nodes:
        state = decode_json(docker('inspect', '--format', template, node))
        require(state['owner'] == owner, 'startup voter ownership changed')
        require(state['running'] is True,
                f"voter exited during startup: {node} (exit {state['exit_code']}); inspect retained node log")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--image')
    parser.add_argument('--profile', type=Path, required=True)
    parser.add_argument('--profile-name', default='local-q0')
    parser.add_argument('--scenario', choices=['healthy', 'slow-follower', 'leader-loss', 'minority-partition', 'disk-stall', 's3-outage', 's3-recovery', 'snapshot-crash'], default='healthy')
    parser.add_argument('--fault-profile', type=Path)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--context', default='colima-cellar-multi-raft')
    parser.add_argument('--port-base', type=port_base, default=20000)
    parser.add_argument('--workspace-tmpfs', action='store_true', help='mount only disposable command scratch in bounded node memory')
    parser.add_argument('--workspace-limit', type=int, help='cap concurrent physical workspaces per voter independently of bytes')
    parser.add_argument('--workspace-slots', type=int, default=1, choices=range(1,17))
    parser.add_argument('--reuse-cell-writers', action='store_true')
    parser.add_argument('--lease-reads', action='store_true',
                        help='serve linearizable leader reads from a quorum-renewed read lease')
    parser.add_argument('--group-commit-linger-us', type=int, default=0,
                        help='let the log worker wait this long for recently active groups; 0 disables')
    parser.add_argument('--group-commit-min-writers', type=int, default=3,
                        help='recently active groups required before the log worker lingers')
    parser.add_argument('--warm-readers', type=int, default=0,
                        help='node-wide read-only SQLite connections parked between same-root reads; 0 disables')
    parser.add_argument('--root-seal-interval-ms', type=int, default=0,
                        help='defer an idle applied-root seal until the oldest unsealed entry is this old; 0 keeps the immediate idle-tick seal')
    parser.add_argument('--consensus-lanes', type=int, default=1,
                        help='consensus worker lanes; groups hash across lanes, 1 keeps one worker')
    parser.add_argument('--seed-delay-ms', type=int, default=0)
    parser.add_argument('--isolated-storage', action='store_true', help='require three pre-mounted guest filesystems')
    parser.add_argument('--reuse-load-http', action='store_true',
                        help='reuse loopback HTTP connections only during short healthy traffic phases')
    parser.add_argument('--reconcile-ambiguous', action='store_true',
                        help='audit original IDs after a failed short Quorum phase, preserving the failure')
    parser.add_argument('--capacity-only', action='store_true')
    parser.add_argument('--observe-log-reclamation', action='store_true', help='retain engine file censuses and a ten-second quiet drain')
    args = parser.parse_args()
    catalog = read_json(args.profile)
    require(catalog.get('format') == 1, 'unsupported profile format')
    profile = validate_profile(catalog['profiles'][args.profile_name])
    if args.capacity_only:
        print(json.dumps(capacity(profile), indent=2))
        return
    args.fault_config = read_json(args.fault_profile) if args.fault_profile else None
    validate_scenario(args.scenario, args.fault_config, profile)
    if args.reuse_load_http:
        require(args.scenario == 'healthy' and not profile.get('sustained'),
                'load HTTP reuse requires a diagnostic healthy run')
    local_placement(profile)
    require(args.port_base <= 65535 - profile['topology']['nodes'], 'port base cannot cover all nodes')
    check_capacity(profile)
    check_arrivals(profile)
    require(0 <= args.seed_delay_ms <= 1000, 'invalid seed pacing')
    quorum_options(args)
    if args.workspace_tmpfs:
        require(args.isolated_storage and profile.get('image_mode', 'extents') == 'extents'
                and profile['resources']['node_memory_bytes'] >= 4 * 1024**3
                and args.workspace_slots == 1 and args.scenario == 'healthy',
                'workspace tmpfs requires isolated healthy extent voters with at least 4 GiB')
    if args.workspace_limit is not None:
        require(1 <= args.workspace_limit <= 256 and not profile.get('sustained')
                and (not args.reuse_cell_writers or args.workspace_limit >= 2*profile.get('sql_workers', 1)),
                'invalid diagnostic workspace limit')
    if args.workspace_slots != 1 or args.reuse_cell_writers or args.workspace_limit is not None:
        require(args.isolated_storage and profile.get('image_mode','extents') == 'extents'
                and 'sql_workers' in profile and (not args.reuse_cell_writers or args.workspace_slots >= 2*profile['sql_workers']),
                'workspace experiment requires isolated storage, explicit workers and sufficient slots')
    if args.reconcile_ambiguous:
        require(args.scenario == 'healthy' and not profile.get('sustained')
                and profile.get('cell_schedule') == 'balanced' and profile['durability'] == 'quorum'
                and profile['read_consistency'] == 'at-least'
                and sum(math.ceil(profile['arrival']['rate_per_second'] * profile['timing'][key])
                        for key in ('measurement_seconds', 'warmup_seconds')) <= 160000,
                'diagnostic recovery requires a short balanced healthy Quorum profile')
    require(not profile.get('sustained') or args.scenario == 'healthy', 'sustained profile requires healthy scenario')
    require(profile['timing']['soak_seconds'] == 0, 'soak requires fault scheduling and bounded offline history checking')
    require(args.context.startswith('colima-cellar-multi-raft'), 'use the separate Cellar Colima profile')
    require(args.output is not None and not args.output.exists(), 'provide a new output directory')
    require(args.image is not None, 'provide --image')
    def docker(*command):
        # Never print arguments: credentials may appear in container environment.
        result = subprocess.run(['docker', '--context', args.context, *command], text=True, capture_output=True,
                                timeout=15 if command[0] in ('pause', 'unpause', 'inspect', 'exec') else None)
        require(result.returncode == 0, f'Docker {command[0]} failed (arguments and environment omitted)')
        return (result.stdout + (result.stderr if command[0] == 'logs' else '')).strip()
    build = verify_image(args.image, docker)
    build['source_revision'] = subprocess.check_output(['git', '-C', str(ROOT), 'rev-parse', 'HEAD'], text=True).strip()
    build['working_tree_dirty'] = bool(subprocess.check_output(['git', '-C', str(ROOT), 'status', '--porcelain'], text=True).strip())
    cpus = int(docker('info', '--format', '{{.NCPU}}'))
    memory = int(docker('info', '--format', '{{.MemTotal}}'))
    minimum = vm_requirements(profile['topology']['nodes'], profile['resources'])
    require(cpus >= minimum['cpus'] and memory >= minimum['memory_bytes'], 'insufficient dedicated VM resources')
    require(not docker('ps', '-q', '--filter', f'label={LABEL}'), 'stop the previous owned experiment before starting another')
    args.fault_engine = discover_fault_engine(docker, args.context) if args.fault_config is not None else None
    args.fault_capability = preflight_pause(docker, args.image, lambda node, owner: BoundContainer(**args.fault_engine, node=node, owner=owner)) if args.fault_config is not None else None
    run(args, profile, build, docker, cpus, memory)


def run(args, profile, build, docker, cpus, memory):
    plan = check_capacity(profile)
    node_count = profile['topology']['nodes']
    planned = local_placement(profile)
    layout = profile_layout(profile)
    root = args.output.resolve()
    root.mkdir(parents=True, mode=0o700, exist_ok=False)
    config = root / 'config'
    config.mkdir(mode=0o700)
    run_id = getattr(args, 'run_id', None) or secrets.token_hex(12)
    require(re.fullmatch(r'[0-9a-f]{24}', run_id) is not None, 'invalid run identity')
    prefix = f'cellar-mr14-{run_id}'
    owner = f'{LABEL}={run_id}'
    token, access, secret = secrets.token_hex(32), secrets.token_hex(10), secrets.token_hex(32)
    (config / 'token').write_text(token)
    for index in range(1, node_count + 1):
        (config / f'process{index}').write_bytes(secrets.token_bytes(16))
    for name in ('ca.der', 'server.der', 'key.der'):
        shutil.copyfile(ROOT / 'crates/cellar/transport/tcp/fixtures' / name, config / name)
    for path in config.iterdir():
        path.chmod(0o600)
    nodes = [f'{prefix}-node{i}' for i in range(1, node_count + 1)]
    bases = [f'http://127.0.0.1:{args.port_base+i}' for i in range(1, node_count + 1)]
    report = {'format': 1, 'run_id': run_id, 'prefix': prefix, 'context': args.context, 'build': build,
              'profile': profile, 'profile_sha256': input_digest(profile), 'scenario': args.scenario,
              'fault_profile': args.fault_config, 'fault_profile_sha256': input_digest(args.fault_config),
              'fault_capability': args.fault_capability,
              'fault_engine': args.fault_engine,
              'runner_sha256': {name: hashlib.sha256((ROOT / 'tools/perf' / name).read_bytes()).hexdigest() for name in ('raft_run.py', 'raft_workload.py', 'raft_history.py', 'raft_storage.py', 'raft_analyze.py', 'raft_metrics.py', 'raft_topology.py', 'raft_groups.py', 'raft_faults.py', 'raft_probe_http.py', 'store_faults.py', 'workload_recovery.py', 'raft_docker.py', 'raft_kernel.py', 'raft_log_files.py', 'raft.py', 'run.py')},
              'capacity': plan, 'placement': planned, 'vm': {'cpus': cpus, 'memory_bytes': memory},
              'completed': False, 'reconciled': False, 'log_reclamation_observed': args.observe_log_reclamation,
              'limitations': ['One local VM and RustFS; no independent failure domains or Amazon S3 qualification.',
                              'Only the recorded scenario is covered; no disk-stall, partition, crash, all-disk-loss restore or soak qualification.',
                              'No matched Fleet/bucket baseline measurement yet.',
                              'Engine/SQL and object API work, Raft socket bytes below TLS and controller attempts are measured; SDK-internal retries, TCP retransmissions, physical device I/O and instrumentation overhead remain unqualified.']}
    def save():
        (root / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
    save()
    ledger_class = DistributedLedger if profile.get('cell_schedule') == 'balanced' else Ledger
    report['ledger_sync'] = {'max_records': getattr(ledger_class, 'MAX_BATCH', 1),
                             'gather_seconds': getattr(ledger_class, 'GATHER_SECONDS', 0),
                             'gather_records': getattr(ledger_class, 'GATHER_RECORDS', 1)}
    ledger = ledger_class(root / 'operations.jsonl')
    stop = threading.Event()
    sampler = None
    fault = None
    try:
        # Campaigns reserve an explicit CIDR; standalone invocations can retain
        # Docker allocation. Neither path prunes retained networks.
        subnet_option = ['--subnet', args.subnet] if getattr(args, 'subnet', None) else []
        network = json.loads(docker('network', 'inspect', docker('network', 'create', '--label', owner, *subnet_option, prefix)))
        subnet = network[0]['IPAM']['Config'][0]['Subnet']
        import ipaddress
        net = ipaddress.ip_network(subnet)
        require(net.version == 4 and net.prefixlen <= 24, 'unsupported Docker subnet')
        require(not getattr(args, 'subnet', None) or str(net) == args.subnet, 'Engine allocated a different explicit subnet')
        network_prefix = '.'.join(str(net.network_address).split('.')[:3])
        report['network'] = subnet
        # Copy through an owned, never-started helper. Host paths on external
        # workspace volumes need not be mounted into the selected Colima VM.
        config_volume = prefix + '-config'
        docker('volume', 'create', '--label', owner, config_volume)
        helper = docker('create', '--name', prefix + '-config-copy', '--label', owner,
                        '--network', 'none', '-v', config_volume + ':/config',
                        '--entrypoint', '/bin/true', args.image)
        report['config_helper'] = helper
        docker('cp', str(config) + '/.', helper + ':/config')
        disks = getattr(args, 'disks', None)
        runtime_bounds = getattr(args, 'runtime_bounds', [])
        isolated = getattr(args, 'isolated_storage', False)
        def storage(name):
            flags = raft_storage.arguments(name, isolated)
            if getattr(args, 'workspace_tmpfs', False) and name in nodes:
                flags.extend(raft_storage.scratch_arguments())
            return flags
        if isolated:
            require(disks is None, 'cannot replace managed disk bounds')
            report['storage_devices'] = raft_storage.prepare(docker, args.image, owner, nodes, prefix + '-store')
            save()
        elif disks is not None:
            disks.prepare()
            disks.create(prefix + '-store')
        else:
            docker('volume', 'create', '--label', owner, prefix + '-store')
        docker('run', '--rm', '--network', 'none', '--label', owner, *storage(prefix + '-store'), '--entrypoint', 'chown', args.image, '10001:10001', '/data')
        resources = profile['resources']
        store_cpu = node_count * resources['node_cpus']
        docker('run', '-d', *getattr(args, 'store_runtime_bounds', runtime_bounds), '--name', prefix + '-store', '--label', owner, '--network', prefix, '--network-alias', 'rustfs',
               '--cpus', '2', '--cpuset-cpus', f'{store_cpu},{store_cpu+1}', '--memory', '4g', '--memory-swap', '4g',
               '-p', f'127.0.0.1:{args.port_base}:9000', *storage(prefix + '-store'),
               '-e', 'RUSTFS_ACCESS_KEY=' + access, '-e', 'RUSTFS_SECRET_KEY=' + secret,
               '-e', 'RUSTFS_CONSOLE_ENABLE=false', RUSTFS, '/data')
        deadline = time.monotonic() + 120
        while True:
            try:
                create_bucket(f'http://127.0.0.1:{args.port_base}', 'raft-perf', access, secret)
                break
            except Exception:
                if time.monotonic() > deadline:
                    raise RuntimeError('disposable RustFS startup failed') from None
                time.sleep(1)
        for node in nodes:
            if disks is not None:
                disks.create(node)
            elif not isolated:
                docker('volume', 'create', '--label', owner, node)
        execution_env = ['-e', 'RAFT_SMALL_DELTA=1'] if 'max_payload_bytes' in profile else []
        if 'sql_workers' in profile:
            execution_env.extend(['-e', f"RAFT_SQL_WORKERS={profile['sql_workers']}"])
        slots = getattr(args, 'workspace_slots', 1)
        reuse = getattr(args, 'reuse_cell_writers', False)
        report.update(workspace_slots=slots, reuse_cell_writers=reuse, seed_delay_ms=getattr(args,'seed_delay_ms',0))
        if slots != 1:
            # Hold room for the full 16 MiB envelope, regardless of actual
            # scratch occupancy. The three voters may share one guest disk.
            free = docker('run', '--rm', '--network', 'none', '--label', owner,
                          '--mount', 'type=bind,src=/mnt/cellar-sql,dst=/sql,readonly',
                          '--entrypoint', 'df', args.image, '-Pk', '/sql')
            require(int(free.splitlines()[-1].split()[3]) >= node_count * (640 * slots + 768) * 1024,
                    'SQL device cannot cover requested workspace reservations')
        if getattr(args, 'workspace_limit', None) is not None:
            report['workspace_limit'] = args.workspace_limit
            # Explicitly bounded workspace trials must not inherit the
            # independent 512-entry writer cache. The reuse switch still
            # enables the host's one-per-worker fallback when requested.
            report['warm_writers'] = 0
            execution_env.extend(['-e', f'RAFT_WORKSPACE_LIMIT={args.workspace_limit}', '-e', 'RAFT_WARM_WRITERS=0'])
        if slots != 1:
            execution_env.extend(['-e', f'RAFT_WORKSPACE_SLOTS={slots}'])
        if reuse:
            execution_env.extend(['-e','RAFT_REUSE_CELL_WRITERS=1'])
        options, option_env = quorum_options(args)
        report['quorum_options'] = options
        execution_env.extend(option_env)
        report['initialization'] = json.loads(docker('run', '--rm', *runtime_bounds, '--label', owner, '--network', prefix,
            *node_flags(0, resources),
            *storage(nodes[0]), '-v', config_volume + ':/config:ro',
            '-e', 'RAFT_INITIALIZE=1', '-e', 'RAFT_NODE=1', '-e', f'RAFT_NODES={node_count}',
            '-e', f"RAFT_CELLS={layout.total}", '-e', f"RAFT_CELLS_PER_GROUP={layout.occupancy}",
            *execution_env, '-e', 'RAFT_WORKLOAD=reference', '-e', f"RAFT_IMAGE_STORAGE={profile.get('image_mode', 'extents')}",
            '-e', f'RAFT_NETWORK_PREFIX={network_prefix}',
            '-e', 'AWS_ACCESS_KEY_ID=' + access, '-e', 'AWS_SECRET_ACCESS_KEY=' + secret, args.image))
        require(report['initialization'] == {'initialized_groups':len(layout.groups), 'cells':layout.total,
            'cells_per_group':layout.occupancy}, 'shared setup population differs')
        save()
        for index, node in enumerate(nodes, 1):
            docker('run', '-d', *runtime_bounds, '--name', node, '--label', owner, '--network', prefix, '--ip', f'{network_prefix}.{10+index}',
                   *node_flags(index-1, resources),
                   '--ulimit', 'nofile=65536:65536', '-p', f'127.0.0.1:{args.port_base+index}:8082',
                   *storage(node), '-v', config_volume + ':/config:ro',
                   '-e', f'RAFT_NODE={index}', '-e', f'RAFT_NODES={node_count}', '-e', f"RAFT_CELLS={profile['cells']['total']}",
                   '-e', f"RAFT_CELLS_PER_GROUP={layout.occupancy}",
                   '-e', f"RAFT_STARTUP_TIMEOUT_MS={profile['timing']['startup_seconds']*1000}",
                   '-e', f"RAFT_TICK_MS={profile['tick_ms']}", '-e', 'RAFT_QUEUE_ITEMS=4096',
                   *execution_env, '-e', 'RAFT_WORKLOAD=reference', '-e', f"RAFT_DURABILITY={profile['durability']}",
                   '-e', f"RAFT_IMAGE_STORAGE={profile.get('image_mode', 'extents')}",
                   '-e', f'RAFT_NETWORK_PREFIX={network_prefix}',
                   '-e', 'AWS_ACCESS_KEY_ID=' + access, '-e', 'AWS_SECRET_ACCESS_KEY=' + secret, args.image)
        print(f'Created {prefix} in {args.context}; waiting for actual group leadership.', flush=True)
        def balance(cell):
            try:
                assigned = layout.members(cell, node_count)
                primary = assigned[0]
                code, state = request(bases[primary-1], f'/admin/{cell}', token)
                if code != 200 or state['cell'] != cell or state['node'] != primary:
                    return False
                leader = state['leader']
                if type(leader) is not int or leader not in assigned:
                    return False
                if leader != primary:
                    request(bases[leader-1], f'/admin/{cell}', token, method='POST')
                    return False
                return state['ready'] and state['role'] == 'Leader'
            except (OSError, ValueError):
                return False
        if isolated:
            report['storage_mounts'] = raft_storage.capture(docker, nodes + [prefix + '-store'])
            raft_storage.verify(report, node_count)
            save()
        def placement_progress(message):
            startup_processes(docker, nodes, run_id)
            print(message, flush=True)
        wait_for_placement(profile['cells']['total'], balance, time.monotonic() + profile['timing']['startup_seconds'], placement_progress)
        if getattr(args, 'workspace_tmpfs', False):
            report['workspace_tmpfs'] = True
            report['scratch_filesystems'] = raft_storage.capture_scratch(docker, nodes)
            raft_storage.verify(report, node_count)
            save()
        topology = {}
        def capture_topology(edge):
            rows = []
            try:
                for cell in range(profile['cells']['total']):
                    for node, base in enumerate(bases, 1):
                        code, view = request(base, f'/admin/{cell}', token)
                        rows.append({'cell': cell, 'node': node, 'status': code, 'response': view})
            finally:
                topology[edge] = rows
                (root / 'topology.json').write_text(json.dumps(topology) + '\n')
            verify_topology(rows, profile['cells']['total'], node_count, layout.occupancy)
        capture_topology('before')
        report['limits'] = [captured_node_limits(json.loads(docker('inspect', '--format', '{{json .HostConfig}}', node))) for node in nodes]
        report['store_limits'] = captured_node_limits(json.loads(docker('inspect', '--format', '{{json .HostConfig}}', prefix + '-store')))
        if disks is not None:
            report['bounded_storage'] = True
            report['storage_host_configs'] = [json.loads(docker('inspect', '--format', '{{json .HostConfig}}', node))
                                            for node in nodes + [prefix + '-store']]
            # Retain only resource fields; Env contains private credentials.
        verify_resources(report, node_count)
        # Resource quotas, bounded scratch and log caps are checked together above.
        for node in nodes:
            require(docker('exec', node, 'sha256sum', '/proc/1/exe').split()[0] == build['binary_sha256'], 'deployed executable differs from verified image')
        load_http = None
        report['reuse_load_http'] = getattr(args, 'reuse_load_http', False)
        def send(cell, operation, body, headers, member=None):
            node = layout.members(cell, node_count)[0 if operation == 'command' else 1] - 1
            if member is not None:
                node = member
            if operation == 'command':
                extra = {'x-command-id': headers['command_id'], 'x-retry-until-ms': str(headers['retry_until_ms'])}
            else:
                extra = voter_read_headers(body['consistency'], headers.get('min_version'), node + 1,
                                           audit=member is not None)
            began = time.monotonic_ns()
            code, reply = request(bases[node], f'/cells/{cell}', token, method='POST' if operation == 'command' else 'GET', body=body if operation == 'command' else None, headers=extra, load_http=load_http)
            observer = getattr(args, 'archive_observer', None)
            if observer is not None and operation == 'command' and code == 200:
                observer.acknowledge(cell, reply, began)
            return code, reply
        def capture():
            rows = []
            for node, base in enumerate(bases, 1):
                began = time.monotonic_ns()
                code, sample = request(base, '/metrics', token)
                ended = time.monotonic_ns()
                require(code == 200, 'node metrics unavailable')
                rows.append({'node': node, 'started_ns': began, 'finished_ns': ended, 'sample': sample})
            return rows
        measurements, kernel, log_files = {}, {}, {}
        def boundary(phase, edge):
            if args.observe_log_reclamation:
                log_files.setdefault(phase, {})[edge] = raft_log_files.capture(docker, nodes, run_id)
                (root / 'log-files.json').write_text(json.dumps(log_files) + '\n')
            kernel.setdefault(phase, {})[edge] = capture_kernel(docker, nodes + [prefix + '-store'], run_id)
            (root / 'kernel-measurements.json').write_text(json.dumps(kernel) + '\n')
            measurements.setdefault(phase, {})[edge] = capture()
            (root / 'measurements.json').write_text(json.dumps(measurements) + '\n')
            samples(measurements[phase][edge], node_count)
            verify_workspace_settings(measurements[phase][edge], report)
            verify_populations(measurements[phase][edge], planned, profile)

        def sample():
            try:
                with (root / 'resources.jsonl').open('x') as stream, (root / 'node-samples.jsonl').open('x') as internal, (root / 'probe-timings.jsonl').open('x') as probes:
                    next_log_sample = 0
                    while not stop.is_set():
                        if args.observe_log_reclamation and time.monotonic() >= next_log_sample:
                            observed = raft_log_files.capture(docker, nodes, run_id)
                            with (root / 'log-files-periodic.jsonl').open('a') as census:
                                census.write(json.dumps(observed) + '\n')
                            next_log_sample = time.monotonic() + 5
                        observer = getattr(args, 'archive_observer', None)
                        if observer is not None:
                            observer.capture(lambda cell: request(bases[layout.members(cell, node_count)[0]-1], f'/admin/{cell}', token))
                        stats = docker('stats', '--no-stream', '--format', '{{json .}}', *nodes, prefix + '-store')
                        for row in stats.splitlines():
                            stream.write(json.dumps({'monotonic': time.monotonic(), 'stats': json.loads(row)}) + '\n')
                        stream.flush()
                        observations = capture()
                        internal.write(json.dumps(observations) + '\n')
                        internal.flush()
                        samples(observations, node_count)
                        verify_workspace_settings(observations, report)
                        verify_populations(observations, planned, profile)
                        # Diagnostic-only: incomplete/failed reads remain explicit
                        # and cannot establish a fault witness or qualify a run.
                        for node, base in enumerate(bases, 1):
                            began = time.monotonic_ns()
                            try:
                                code, value = request(base, '/probe-timings', token)
                                row = {'status': code, 'response': value}
                            except Exception as error:
                                row = {'error_type': type(error).__name__}
                            probes.write(json.dumps({'node': node, 'started_ns': began,
                                'finished_ns': time.monotonic_ns(), **row}) + '\n')
                        probes.flush()
                        stop.wait(1)
            except Exception as error:
                report['sampler_failure'] = str(error)
        sampler = threading.Thread(target=sample)
        sampler.start()
        report['startup_kernel'] = capture_kernel(docker, nodes + [prefix + '-store'], run_id)
        report['seeding_started_monotonic_seconds'] = time.monotonic()
        state = {}
        for cell in range(profile['cells']['total']):
            if report['seed_delay_ms']:
                time.sleep(report['seed_delay_ms'] / 1000)
            change = {'kind': 'initialize', 'database_bytes': profile['database_bytes'][cell % len(profile['database_bytes'])]}
            command_id = hashlib.sha256(f'{run_id}:{cell}'.encode()).hexdigest()[:32] + ':1'
            headers = {'command_id': command_id, 'retry_until_ms': int(time.time()*1000) + profile['timing']['retry_window_ms']}
            original = {'event': 'seed_invoke', 'monotonic_seconds': time.monotonic(), 'cell': cell,
                        'input': change, 'input_sha256': input_digest(change), **headers}
            ledger.append(original)
            recovered = False
            try:
                code, reply = send(cell, 'command', change, headers)
                if getattr(args, 'reconcile_ambiguous', False) and seed_timeout(code, reply):
                    reply = recover_seed(root, report, original, (code, reply), send, balance=balance)
                    report.setdefault('recovered_seeds', []).append(cell)
                    code, recovered = 200, True
            except Exception:
                report['seed_failure_observations'] = observe_failed_seed(cell, bases, token, docker, nodes + [prefix + '-store'], run_id, layout)
                raise
            ledger.append({'event': 'seed_complete', 'monotonic_seconds': time.monotonic(), 'cell': cell,
                           'status': code, 'response': reply, 'recovered': recovered})
            expected, changed = model(None, change)
            valid = code == 200 and reply['state'] == expected and reply['changed'] == changed and reply['durability'] == profile['durability']
            if not valid:
                report['seed_failure_observations'] = observe_failed_seed(cell, bases, token, docker, nodes + [prefix + '-store'], run_id, layout)
            require(valid, 'seed failed; retain original command identity and ledger')
            state[cell] = {'state': expected, 'next_sequence': 2, 'version_token': reply['version_token'], 'index': reply['index']}
        def wait_archive(phase):
            def probe(cell):
                return request(bases[layout.members(cell, node_count)[0]-1], f'/admin/{cell}', token)
            with (root / 'archive-progress.jsonl').open('a') as progress:
                return drain_archive(profile, phase, layout, state, probe, progress)
        report['seeding_finished_monotonic_seconds'] = time.monotonic()
        report['initial_archive'], report['initial_archive_seconds'] = wait_archive('initial')
        if args.fault_config is not None:
            if is_store_fault(args.fault_config):
                control = BoundContainer(**args.fault_engine, node=prefix + '-store', owner=run_id)
                fault = StorePause(root, args.scenario, args.fault_config, profile, prefix, run_id, control)
            else:
                control = BoundContainer(**args.fault_engine, node=f"{prefix}-node{args.fault_config['node']}", owner=run_id)
                probe_http = ProbeHTTP()
                fault = SlowFollower(root, args.scenario, args.fault_config, profile, prefix, run_id, control,
                                     lambda cell, timeout, probe_id, trace: request(bases[layout.members(cell, node_count)[0]-1], f'/admin/{cell}', token, timeout=timeout,
                                         headers={'x-cellar-probe': probe_id}, http_trace=trace, http_client=probe_http), control.close)
        for phase, seconds in [('warmup', profile['timing']['warmup_seconds']), ('measurement', profile['timing']['measurement_seconds'])]:
            if seconds:
                print(f'{phase}: {seconds}s, {profile["arrival"]["rate_per_second"]} offered operations/sec', flush=True)
                boundary(phase, 'before')
                if getattr(args, 'archive_observer', None) is not None:
                    args.archive_observer.phase = phase
                if report['reuse_load_http']:
                    load_http = LoadHTTP(bases, profile['arrival']['max_inflight'])
                try:
                    report[phase] = run_load(profile, phase, seconds, state, ledger, send, run_id,
                                             on_start=fault.start if fault and phase == 'measurement' else None)
                finally:
                    if load_http is not None:
                        report.setdefault('load_http', {})[phase] = load_http.close()
                        load_http = None
                if fault and phase == 'measurement':
                    fault.finish()
                recover = getattr(args, 'reconcile_ambiguous', False) and report[phase]['ambiguous']
                try:
                    boundary(phase, 'after')
                except (OSError, ValueError) as error:
                    if not recover:
                        raise
                    # A failed metrics request cannot make the phase pass or
                    # take precedence over recovery of the original identities.
                    report['boundary_failure'] = {'phase': phase, 'type': type(error).__name__}
                if recover:
                    # Stop issuing traffic. Audit exact duplicate commands in a
                    # separate journal, and never resume or credit this phase.
                    report['traffic_objectives_met'] = False
                    report['reconciliation_phase'] = phase
                    save()
                    report['recovery'], resolutions = recover_commands(root, report, send)
                    history = reconcile(root / 'operations.jsonl', resolutions=resolutions)
                    report['replayed_commands'] = history['recovered_commands']
                    save()
                    confirmations = []
                    for result in resolutions:
                        cell = result['cell']
                        expected = result['response']
                        code, reply = send(cell, 'query', {'consistency': 'at-least'},
                                           {'min_version': expected['version_token']})
                        require(code == 200 and reply['state'] == expected['state']
                                and reply['served_by'] == layout.members(cell, node_count)[1]
                                and reply['index'] >= expected['index']
                                and all(reply[k] == expected[k] for k in ('cell', 'group', 'group_incarnation', 'incarnation')),
                                'recovered receipt differs from follower')
                        confirmations.append({'cell': cell, 'response': reply})
                    (root / 'recovery-reads.json').write_text(json.dumps(confirmations) + '\n')
                    report['recovery_reads'] = len(confirmations)
                    raise ValueError('ambiguous traffic failed despite subsequent receipt reconciliation')
                if not (args.scenario == 's3-recovery' and phase == 'measurement'):
                    require(not report[phase]['ambiguous'] and not report[phase]['blocked_cells'], 'ambiguous history requires reconciliation before continuing')
        resolutions = []
        if args.scenario == 's3-recovery':
            report['recovery'], resolutions = recover_commands(root, report, send)
            reconcile(root / 'operations.jsonl', resolutions=resolutions)
            apply_resolutions(state, resolutions, raft_position)
        report['performance'] = phases(measurements, bool(profile['timing']['warmup_seconds']), node_count)
        report['kernel'] = analyze_kernel(kernel, report)
        report['memory_objectives_met'] = all(row['memory_objective_met'] for row in report['kernel']['measurement'])
        # The full replica audit issues three extra reads per cell. On
        # balanced healthy runs start the archive clock before those reads,
        # so the archive gets no unmeasured head start and both drains are
        # observable independently. Keep fault recovery ordering unchanged.
        archive_first = args.scenario == 'healthy' and profile.get('cell_schedule') == 'balanced'
        report['archive_before_replica_audit'] = archive_first
        archive_failure = None
        if archive_first:
            try:
                report['final_archive'], report['final_archive_seconds'] = wait_archive('final')
            except ValueError as error:
                archive_failure = error
                report['final_archive_failure'] = str(error)
        replicas = audit_replicas(root, state, lambda cell: members(cell, node_count, layout), send, report)
        (root / 'replicas.json').write_text(json.dumps(replicas) + '\n')
        report['replicas_verified_monotonic_seconds'] = time.monotonic()
        if archive_failure is not None:
            raise archive_failure
        if not archive_first:
            report['final_archive'], report['final_archive_seconds'] = wait_archive('final')
        if getattr(args, 'archive_observer', None) is not None:
            args.archive_observer.capture(lambda cell: request(bases[layout.members(cell, node_count)[0]-1], f'/admin/{cell}', token))
        report['store_recovery_verified_monotonic_seconds'] = time.monotonic()
        if args.observe_log_reclamation:
            # Same fixed quiet window on both binaries; no workload is added.
            time.sleep(10)
            log_files['settled'] = raft_log_files.capture(docker, nodes, run_id)
            (root / 'log-files.json').write_text(json.dumps(log_files) + '\n')
        capture_topology('after')
        report['summary'] = summarize_ledger(root / 'operations.jsonl', 'measurement', profile['timing']['measurement_seconds'], sustained=profile.get('sustained', False))
        require(report['summary']['counts']['offered'] == report['measurement']['offered'], 'offered ledger mismatch')
        report['history'] = reconcile(root / 'operations.jsonl', resolutions=resolutions, sustained=profile.get('sustained', False))
        with (root / 'operations.jsonl').open() as stream:
            distribution = verify_traffic((decode_json(line) for line in stream), profile)
        if distribution is not None:
            report['distribution'] = distribution
        report['fault_result'] = fault_evidence(root, report, summarize_ledger, decode_json)
        report['cgroups'] = [{'node': node, 'cpu_max': docker('exec', node, 'cat', '/sys/fs/cgroup/cpu.max'),
            'memory_max': int(docker('exec', node, 'cat', '/sys/fs/cgroup/memory.max')),
            'swap_max': int(docker('exec', node, 'cat', '/sys/fs/cgroup/memory.swap.max')),
            'memory_peak': int(docker('exec', node, 'cat', '/sys/fs/cgroup/memory.peak')),
            'cpu_stat': docker('exec', node, 'cat', '/sys/fs/cgroup/cpu.stat'),
            'memory_events': docker('exec', node, 'cat', '/sys/fs/cgroup/memory.events')} for node in nodes]
        require(all(cgroup_matches(row, profile['resources']) for row in report['cgroups']), 'actual cgroup mismatch')
        report['reconciled'] = True
        report['traffic_objectives_met'] = traffic_objectives(report['summary'], profile, distribution)
        report['completed'] = True
    except Exception as error:
        report['failure'] = str(error)
        raise
    finally:
        if fault:
            fault.close()
        stop.set()
        if sampler:
            sampler.join()
        ledger.close()
        if args.observe_log_reclamation and report.get('completed'):
            try:
                periodic = [decode_json(line) for line in (root / 'log-files-periodic.jsonl').read_text().splitlines()]
                report['log_reclamation'] = raft_log_files.analyze(log_files, periodic, report)
            except Exception as error:
                report['completed'] = False
                report['log_reclamation_failure'] = str(error)
        if report.get('sampler_failure'):
            report['completed'] = False
        for node in nodes:
            try:
                (root / f'{node}.log').write_text(docker('logs', node))
            except ValueError:
                pass
        save()
        print(f'Evidence retained at {root}; containers and volumes retained under {prefix}.', flush=True)
    require(report['completed'], 'run incomplete; inspect retained report and raw observations')


if __name__ == '__main__':
    main()
