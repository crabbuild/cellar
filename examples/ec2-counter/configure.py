# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"""Freeze measurements on one fresh EC2 guest before starting its counter service."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil

MIB = 1 << 20


def policy(owner):
    def bounds(memory):
        return dict(engine_slots=1, durable_bytes=64*MIB, memory_bytes=memory*MIB)

    return dict(
        owner=owner, nodes=10, cells=20, cells_per_group=2, group_capacity=10,
        incarnation=list(hashlib.sha256(owner.encode()).digest()[:16]),
        # Virtual machines do not prove separate physical servers.
        physical_host=[90]*16, image_bytes=4*MIB, extent_bytes=1536*MIB,
        replay_extent_bytes=128*MIB, durable_bytes=4096*MIB,
        storage=dict(metadata_bytes=128*MIB, raft_bytes=512*MIB,
                     images_bytes=4096*MIB, replay_bytes=384*MIB,
                     object_store_bytes=4096*MIB, snapshot_scratch_bytes=128*MIB,
                     extent_cache_bytes=64*MIB),
        resources=dict(
            placement=dict(revision=1, distinct_regions=False, distinct_zones=False,
                           max_work=10_000_000),
            durable_overhead_bytes=2752*MIB, resident=bounds(32), peak=bounds(64),
            reserve=dict(engine_slots=1, durable_bytes=128*MIB, memory_bytes=64*MIB)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('bucket')
    parser.add_argument('node', type=int, choices=range(1, 11))
    parser.add_argument('ip')
    parser.add_argument('zone')
    parser.add_argument('--start-balanced', action='store_true',
                        help='fresh ten-node comparison only')
    args = parser.parse_args()
    config = Path('/config')
    mem = {line.split(':')[0]: int(line.split()[1])*1024
           for line in Path('/proc/meminfo').read_text().splitlines()}
    disk = shutil.disk_usage('/data')
    fleet = policy(args.bucket)
    if mem['SwapTotal'] or disk.free < fleet['durable_bytes']:
        raise RuntimeError('host must have swap disabled and enough free disk')
    measured = dict(node=args.node, start_balanced=args.start_balanced, ip=args.ip, zone=args.zone, bucket=args.bucket,
                    cpu_millis=len(os.sched_getaffinity(0))*1000, memory_bytes=mem['MemTotal'],
                    used_memory_bytes=mem['MemTotal']-mem['MemAvailable'], available_bytes=disk.free)
    record = dict(measured=measured, boot=Path('/proc/sys/kernel/random/boot_id').read_text().strip())
    evidence = json.dumps(record, sort_keys=True).encode()
    with (config/'evidence.json').open('xb') as out:
        out.write(evidence)
    fleet['ec2'] = dict(measured, evidence=list(hashlib.sha256(evidence).digest()))
    with (config/'fleet.json').open('x') as out:
        json.dump(fleet, out)
    with (config/f'process{args.node}').open('xb') as out:
        out.write(os.urandom(16))


if __name__ == '__main__':
    main()
