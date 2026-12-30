#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Reproducible RF3 inventories for comparing endpoint discovery strategies.

This offline fixture shares the managed lab's cell hashing and group identities.
The counts are logical dependencies, not measured I/O or admission evidence.
"""
import argparse
from collections import Counter, defaultdict
import hashlib
import json
from pathlib import Path
import random

from raft_groups import Layout, require


def inventory(nodes, groups, seed):
    require(type(nodes) is int and 3 <= nodes <= 1000, 'invalid fleet size')
    require(type(groups) is int and 1 <= groups <= 8192, 'invalid group count')
    require(type(seed) is int and 0 <= seed < 2**64, 'invalid seed')
    layout = Layout(groups * 32, 32, 'Workload')
    zones = [list(range(start, nodes + 1, 3)) for start in range(1, 4)]
    rng = random.Random(seed)
    for ordinal, group in enumerate(layout.groups):
        # Shuffle independently for each cycle. Consecutive ring placement
        # understates peer fanout and can wrap into the same zone twice.
        voters = []
        for zone in zones:
            slot = ordinal % len(zone)
            if slot == 0:
                rng.shuffle(zone)
            voters.append(zone[slot])
        group['voters'] = voters
    return dict(seed=seed, nodes=nodes, zones=[sorted(zone) for zone in zones],
                groups=layout.groups, cell_groups=layout.assignment)


def dependencies(fixture):
    nodes = fixture['nodes']
    zone_of = {node: zone for zone, members in enumerate(fixture['zones']) for node in members}
    require(len(fixture['zones']) == 3 and sum(map(len, fixture['zones'])) == nodes
            and set(zone_of) == set(range(1, nodes + 1)), 'incomplete zone assignment')
    peers = defaultdict(set)
    observations = Counter()
    histories = set()
    for group in fixture['groups']:
        key = (group['group'], group['incarnation'])
        require(key not in histories, 'duplicate group history')
        histories.add(key)
        voters = group['voters']
        require(len(voters) == 3 and {zone_of.get(node) for node in voters} == {0, 1, 2},
                'each group needs one voter per zone')
        for node in voters:
            peers[node].update(other for other in voters if other != node)
            observations[node] += 1
    # Multiple groups can share a verified physical endpoint. Terminal
    # survivor checks still need a distinct response for every replica.
    return dict(hosts=nodes, groups=len(histories), replicas=sum(observations.values()),
                all_peer_pairs=nodes * (nodes - 1),
                required_voter_pairs=sum(map(len, peers.values())),
                max_voter_peers=max(map(len, peers.values()), default=0),
                max_replicas=max(observations.values(), default=0),
                terminal_batches_min=sum((count + 31) // 32 for count in observations.values()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--nodes', type=int, default=1000)
    parser.add_argument('--groups', type=int, default=8192)
    parser.add_argument('--seed', type=int, default=1)
    parser.add_argument('--output', type=Path, help='write a new synthetic inventory for replay')
    args = parser.parse_args()
    fixture = inventory(args.nodes, args.groups, args.seed)
    summary = dependencies(fixture)
    encoded = (json.dumps(fixture, sort_keys=True, separators=(',', ':')) + '\n').encode()
    if args.output:
        with args.output.open('xb') as stream:
            stream.write(encoded)
    print(json.dumps(dict(summary, seed=args.seed, inventory_sha256=hashlib.sha256(encoded).hexdigest(),
                          mode='synthetic'), sort_keys=True))


if __name__ == '__main__':
    main()
