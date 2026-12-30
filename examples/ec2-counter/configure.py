# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Freeze measurements on one fresh EC2 guest before starting its counter service."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil

MIB = 1 << 20


def policy(owner, *, dense=False):
    def bounds(memory):
        return dict(engine_slots=1, durable_bytes=64*MIB, memory_bytes=memory*MIB)

    if dense:
        return dense_policy(owner)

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


def dense_policy(owner):
    # A smaller enforced SQLite quota still reserves eight image versions.
    # Thirty RF3 copies per node, ten rebuild slots and one reserved slot.
    fleet = policy(owner)
    gib = 1024*MIB
    fleet.update(nodes=5, cells=50_000, cells_per_group=1000, group_capacity=41,
                 image_bytes=256*1024, extent_bytes=84*gib, replay_extent_bytes=3*gib,
                 durable_bytes=178*gib)
    fleet['storage'].update(metadata_bytes=gib, raft_bytes=4*gib, images_bytes=190*gib, extent_cache_bytes=512*MIB,
                            replay_bytes=4*gib)
    resources = fleet['resources']
    resources['durable_overhead_bytes'] = 94*gib
    for key in ('resident', 'peak', 'reserve'):
        resources[key]['durable_bytes'] = 2*gib
    return fleet


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('bucket')
    parser.add_argument('node', type=int, choices=range(1, 11))
    parser.add_argument('ip')
    parser.add_argument('zone')
    parser.add_argument('--start-balanced', action='store_true',
                        help='fresh ten-node comparison only')
    parser.add_argument('--dense', action='store_true', help='five nodes with 50,000 counters')
    args = parser.parse_args()
    if args.dense and (args.node > 5 or args.start_balanced):
        parser.error('dense runs use nodes 1 through 5')
    config = Path('/config')
    mem = {line.split(':')[0]: int(line.split()[1])*1024
           for line in Path('/proc/meminfo').read_text().splitlines()}
    disk = shutil.disk_usage('/data')
    fleet = policy(args.bucket, dense=args.dense)
    pools = sum(fleet['storage'][role+'_bytes'] for role in ('metadata', 'raft', 'images', 'replay'))
    if disk.free < pools:
        raise RuntimeError('measured free space cannot back the storage pools')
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
