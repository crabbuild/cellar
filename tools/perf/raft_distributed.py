#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Build matched local RF3 profiles for the 1,000 active cell throughput goal."""
import argparse
import json
from pathlib import Path

from raft_run import check_capacity, read_json, validate_profile
from raft_topology import check_arrivals, local_placement


def catalog(nodes, schedule, seconds, warmup, small_delta=False, sustained=False, rate=1020, dual_cpu=False, sql_workers=None):
    templates = read_json(Path(__file__).with_name('raft_profiles.json'))['profiles']
    profiles = {}
    for suffix in ('', '-s3'):
        profile = templates['local-five' + suffix]
        profile['topology']['nodes'] = nodes
        profile['cells'] = dict(total=1000, active=1000, per_group=20)
        profile['skew'] = dict(hot_fraction=0, hot_probability=0)
        if schedule == 'balanced':
            profile['cell_schedule'] = 'balanced'
        elif schedule != 'uniform':
            raise ValueError('unsupported schedule')
        if sustained:
            profile['sustained'] = True
        if small_delta:
            profile['max_payload_bytes'] = 1024 * 1024
        if dual_cpu:
            profile['resources'].update(node_cpus=2, node_memory_bytes=4 * 1024**3)
        if sql_workers is not None:
            profile['sql_workers'] = sql_workers
        profile['arrival'] = dict(rate_per_second=rate, max_inflight=256, max_lateness_ms=100)
        profile['timing'].update(warmup_seconds=warmup, measurement_seconds=seconds)
        profile['slo']['min_completed_per_second'] = 1000
        profile['qualification'] = 'Distributed RF3 pilot in a single Colima VM with RustFS. Production capacity remains unqualified.'
        check_capacity(validate_profile(profile))
        local_placement(profile)
        check_arrivals(profile)
        profiles[f'local-{nodes}-1k{suffix}'] = profile
    return {'format': 1, 'profiles': profiles}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--nodes', type=int, choices=(3, 4, 5), required=True)
    parser.add_argument('--schedule', choices=('uniform', 'balanced'), default='balanced')
    parser.add_argument('--rate', type=int, choices=(100, 250, 500, 750, 1020), default=1020,
                        help='diagnostic offered rate, leaves the 1,000/s acceptance floor unchanged')
    parser.add_argument('--dual-cpu', action='store_true', help='pin two vCPUs and 4 GiB per Cellule container')
    parser.add_argument('--sql-workers', type=int, choices=range(1, 17))
    parser.add_argument('--small-delta', action='store_true', help='enforce a 1 MiB encoded delta ceiling')
    parser.add_argument('--sustained', action='store_true', help='allow a balanced 1800-second run with disk-backed replay')
    parser.add_argument('--seconds', type=int, default=120)
    parser.add_argument('--warmup', type=int, default=30)
    print(json.dumps(catalog(**vars(parser.parse_args())), indent=2))
