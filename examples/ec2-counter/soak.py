# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"""Additional survivor endurance window after the unpaced scale-in test."""
import json
from pathlib import Path

from fleet import Fleet, read_json, require, save_new
from measure import run
from verify import check_values

SECONDS = 360
PAIR_INTERVAL_S = 0.4


def soak(root):
    fleet = Fleet(root)
    placement = read_json(root/'in.placement')
    require(placement['operation']['converged'] and not placement.get('diagnostic'),
            'missing completed scale-in')
    members = placement['windows'][-1]['memberships']
    expected = read_json(root/'in.metrics')['values']
    require(len(read_json(root/'in.verified')) == 3*fleet.layout.total,
            'incomplete scale-in verification')
    check_values(fleet, members, expected, root/'soak.before')
    save_new(root/'soak.started', dict(expected=expected, seconds=SECONDS,
                                      pair_interval_s=PAIR_INTERVAL_S))
    metrics = run(fleet, 'soak', SECONDS, expected, members, pair_interval_s=PAIR_INTERVAL_S,
                  failure_path=root/'soak.unresolved')
    save_new(root/'soak.metrics', metrics)
    values = metrics.pop('values')
    require(sum(values)-sum(expected) == metrics['mutate']['count'] == metrics['read']['count']
            and all(after > before for after, before in zip(values, expected))
            and metrics['elapsed_s'] >= SECONDS, 'incomplete endurance window')
    check_values(fleet, members, values, root/'soak.verified')
    report = dict(metrics, total_after=sum(values), pair_interval_s=PAIR_INTERVAL_S,
                  pre_load_reads=3*len(values), verification_reads=3*len(values))
    save_new(root/'soak.public', report)
    print(json.dumps(report))


if __name__ == '__main__':
    soak(Path.cwd())
