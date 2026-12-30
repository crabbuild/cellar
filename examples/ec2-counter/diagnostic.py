# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Measure ingress separately when the placement controller has failed."""
from pathlib import Path
import sys
import time

from fleet import Fleet, node_id, require, save_new
from measure import benchmark
from verify import verify


def observe(fleet, nodes):
    start = fleet.status(1)
    revision = start['revision']
    for node in nodes:
        status = fleet.status(node)
        require(status['state'] == 'Active' and status['revision'] == revision,
                'ingress requires active nodes at a single revision')
    windows = []
    for _ in range(3):
        votes = []
        for ordinal in range(len(fleet.layout.groups)):
            proof = None
            for node in nodes:
                proof = fleet.observe(node, dict(action='ObserveVoters', ordinal=ordinal),
                                      time.monotonic()+15)
                if proof:
                    break
            require(proof and proof['revision'] == revision and proof['ordinal'] == ordinal
                    and len(proof['members']) == len(set(proof['members'].values())) == 3,
                    'invalid RF3 observation')
            votes.append(proof['members'])
        counts = [sum(node_id(i) in g for g in votes) for i in nodes]
        require(sum(counts) == 30, 'voter outside the live fleet')
        require(not windows or votes == windows[-1]['memberships'], 'membership change')
        windows.append(dict(memberships=votes, revision=revision))
        print('verified RF3', revision, counts, flush=True)
        if len(windows) < 3:
            time.sleep(10)
    require(fleet.status(1)['revision'] == revision, 'revision changed')
    return dict(windows=windows, diagnostic=True, worker=start['topology_worker'])


def main(phase):
    prior, count = {'diag5': (None, 5), 'diag10': ('diag5', 10),
                    'return5': ('diag10', 5), 'balanced': (None, 10)}[phase]
    root = Path.cwd()
    fleet = Fleet(root)
    nodes = list(range(1, count+1))
    if phase == 'balanced':
        require(all(fleet.hosts[n]['start_balanced'] for n in nodes), 'fresh comparison only')
        fleet.report['layout'] = fleet.layout.json(count)
        fleet.admit(nodes)
        fleet.install_origins(nodes)
        fleet.seed(initial=count)
    placement = observe(fleet, nodes)
    save_new(root/f'{phase}.placement', placement)
    benchmark(root, fleet, phase, prior, nodes if phase == 'diag10' else None)
    verify(root, phase)
    require(fleet.status(1)['revision'] == placement['windows'][0]['revision'],
            'fleet changed during measurement')


if __name__ == '__main__':
    main(sys.argv[1])
