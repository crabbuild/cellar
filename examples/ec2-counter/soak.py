# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Additional survivor endurance window after the unpaced scale-in test."""
import argparse
import json
from pathlib import Path

from fleet import Fleet, read_json, require, save_new
from measure import run
from verify import check_values

WINDOWS = {'soak': ('in', 360, 0.4), 'repeat': ('soak', 60, 0)}


def soak(root, phase='soak'):
    prior, seconds, interval = WINDOWS[phase]
    fleet = Fleet(root)
    placement = read_json(root/'in.placement')
    require(placement['operation']['converged'] and not placement.get('diagnostic'),
            'missing completed scale-in')
    members = placement['windows'][-1]['memberships']
    if prior == 'soak':
        require(read_json(root/'soak.public')['phase'] == prior, 'missing completed soak')
    expected = read_json(root/f'{prior}.metrics')['values']
    require(len(read_json(root/f'{prior}.verified')) == 3*fleet.layout.total,
            'incomplete prior verification')
    check_values(fleet, members, expected, root/f'{phase}.before')
    save_new(root/f'{phase}.started', dict(expected=expected, seconds=seconds,
                                         pair_interval_s=interval))
    metrics = run(fleet, phase, seconds, expected, members, pair_interval_s=interval,
                  failure_path=root/f'{phase}.unresolved')
    save_new(root/f'{phase}.metrics', metrics)
    values = metrics.pop('values')
    require(sum(values)-sum(expected) == metrics['mutate']['count'] == metrics['read']['count']
            and all(after > before for after, before in zip(values, expected))
            and metrics['elapsed_s'] >= seconds, 'incomplete endurance window')
    check_values(fleet, members, values, root/f'{phase}.verified')
    report = dict(metrics, total_after=sum(values), pair_interval_s=interval,
                  pre_load_reads=3*len(values), verification_reads=3*len(values))
    save_new(root/f'{phase}.public', report)
    print(json.dumps(report))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('phase', choices=WINDOWS, nargs='?', default='soak')
    soak(Path.cwd(), parser.parse_args().phase)
