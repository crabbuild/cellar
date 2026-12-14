#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Price a verified local run in logical request equivalents, never as a provider bill."""
import argparse
from decimal import Decimal
import json
from pathlib import Path

from raft_analyze import analyze
from raft_groups import profile_layout
from raft_metrics import OBJECT_FAMILIES, OBJECT_SUBSETS, samples, snapshot, window_delta
from raft_run import decode_json, read_json, require

# USD per million logical calls. See docs/design/multi-raft/idle-state/object-store.md.
READ = Decimal('0.40')
WRITE = Decimal('5')


def price(gets, puts):
    return str((READ * gets + WRITE * puts) / 1_000_000)


def requests(rows, *, commands=None, groups=None):
    """Take starts once. Subsets and object counts do not add billable requests."""
    require(rows and len({row['source'] for row in rows}) == len(rows), 'duplicate or missing sources')

    require(all('object_head_requests' in row['counters'] for row in rows), 'missing object request counters')

    def starts(name):
        return sum(row['operations']['object_' + name]['started'] for row in rows)

    def count(name):
        return sum(row['counters'][name] for row in rows)

    gets = starts('get')
    puts = sum(starts('put_' + mode) for mode in ('create', 'update', 'overwrite'))
    lists = starts('list')
    total = price(gets, puts + lists)
    report = dict(get_including_head=gets, head=count('object_head_requests'), put=puts,
                  list_streams=lists, delete=starts('delete'), logical_request_usd=total,
                  read_bytes=count('object_get_body_bytes'), confirmed_bytes=count('object_put_confirmed_bytes'),
                  conflicts=count('object_precondition_failures'), missing=count('object_not_found'),
                  provider_attempts=None, provider_bill_usd=None, families=None, subsets=None)
    report['operations'] = {
        name: {key: sum(row['operations'][name][key] for row in rows)
               for key in ('started', 'succeeded', 'failed', 'abandoned')}
        for name in rows[0]['operations'] if name.startswith('object_')
    }
    available = {'object_catalog_reads' in row['counters'] for row in rows}
    require(len(available) == 1, 'mixed attribution schemas')
    if True in available:
        families = {}
        for family in OBJECT_FAMILIES:
            reads, writes = (count(f'object_{family}_{key}') for key in ('reads', 'writes'))
            families[family] = dict(get=reads, put=writes, logical_request_usd=price(reads, writes))
        # A snapshot can straddle the operation start and the family increment.
        # Never silently assign a discrepancy to another owner.
        report['attribution_consistent'] = (sum(f['get'] for f in families.values()) == gets and
                                            sum(f['put'] for f in families.values()) == puts)
        if report['attribution_consistent']:
            report['families'] = families
        report['subsets'] = {key: count(key) for key in OBJECT_SUBSETS}
    if commands is not None:
        report['successful_commands'] = commands
        report['window_usd_per_successful_command'] = str(Decimal(total) / commands) if commands else None
    if groups is not None:
        require(groups > 0 and all(row['owner_sample_interval_us'] > 0 for row in rows), 'invalid quiet window')
        # Each node has its own measured interval. Sum rates then divide by physical groups.
        rate = Decimal(0)
        for row in rows:
            operations = row['operations']
            writes = sum(operations['object_' + key]['started']
                         for key in ('put_create', 'put_update', 'put_overwrite', 'list'))
            amount = price(operations['object_get']['started'], writes)
            rate += Decimal(amount) * 3_600_000_000 / row['owner_sample_interval_us']
        report['logical_usd_per_group_hour'] = str(rate / groups)
        report['minimum_interval_us'] = min(row['owner_sample_interval_us'] for row in rows)
    return report


def cost(root):
    verified = analyze(root)
    report = read_json(root / 'report.json')
    profile = report['profile']
    result = {'revision': report['build']['source_revision'], 'profile_sha256': report['profile_sha256'],
              'rates_usd_per_million': {'get_head': str(READ), 'put_list': str(WRITE)},
              'limitations': 'Node wrapper only. One LIST per stream. Excludes retries, storage and external clients.',
              'post_measurement_through_first_quiet_poll': None, 'quiet': None}
    # Cumulative counts capture enrollment and seed work before the first timed phase,
    # including startup only from the point where each node's wrapper was installed.
    nodes = profile['topology']['nodes']
    boundaries = read_json(root / 'measurements.json')
    first_phase = 'warmup' if 'warmup' in boundaries else 'measurement'
    initial = samples(boundaries[first_phase]['before'], nodes)
    result['startup_and_seed'] = requests([snapshot(row['sample']['performance']) for row in initial.values()])
    if first_phase == 'warmup':
        result['between_phases'] = requests(window_delta(samples(boundaries['warmup']['after'], nodes),
                                                        samples(boundaries['measurement']['before'], nodes)))
    commands = 0
    with (root / 'operations.jsonl').open() as stream:
        for line in stream:
            event = decode_json(line)
            if (event.get('phase') == 'measurement' and event['event'] == 'complete'
                    and event['operation'] == 'command' and event['outcome'] == 'completed'):
                commands += 1
    for phase, rows in verified['performance'].items():
        result[phase] = requests(rows, commands=commands if phase == 'measurement' else None)
    if report['log_reclamation_observed']:
        # Only complete polls inside the quiet period after replica and archive checks.
        start = report['store_recovery_verified_monotonic_seconds']
        first = last = None
        with (root / 'node-samples.jsonl').open() as stream:
            for line in stream:
                rows = decode_json(line)
                if all(row['started_ns'] >= start * 1e9 and row['finished_ns'] <= (start + 10) * 1e9
                       for row in rows):
                    current = samples(rows, profile['topology']['nodes'])
                    if first is None:
                        first = current
                    else:
                        last = current
        if first is not None:
            end = samples(boundaries['measurement']['after'], nodes)
            result['post_measurement_through_first_quiet_poll'] = requests(window_delta(end, first))
        if last is not None:
            result['quiet'] = requests(window_delta(first, last), groups=len(profile_layout(profile).groups))
    return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('run_directory', type=Path)
    print(json.dumps(cost(parser.parse_args().run_directory), indent=2))
