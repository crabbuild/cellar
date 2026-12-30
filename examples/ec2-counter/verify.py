# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Read every counter through every current RF3 voter, outside the timed interval."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import sys

from fleet import Fleet, read_json, request, require, save_new


def verify(root, phase):
    fleet = Fleet(root)
    placement = read_json(root/f'{phase}.placement')
    members = placement['windows'][-1]['memberships']
    metrics = read_json(root/f'{phase}.metrics')
    prior = read_json(root/f'{phase}-warm.started')['expected']
    warm = read_json(root/f'{phase}-warm.metrics')
    require(sum(metrics['values']) == sum(prior)+warm['mutate']['count']+metrics['mutate']['count'],
            'observed total differs from the acknowledged increment ledger')
    check_values(fleet, members, metrics['values'], root/f'{phase}.verified')


def read_voters(fleet, members, values, *, workers):
    require(len(values) == fleet.layout.total, 'incomplete ledger')

    def audit(lane):
        checked = []
        for cell in range(lane, len(values), workers):
            expected = values[cell]
            group = fleet.layout.group(cell)
            for node, member in members[group['ordinal']].items():
                owner = int(node[:2], 16)
                code, result = request(fleet.base(owner), f'/counters/{cell}', fleet.token,
                                       headers={'x-read-consistency': 'linearizable',
                                                'x-query-members': str(member),
                                                'x-query-attempt-ms': '5000'})
                require(code == 200 and result['served_by'] == member
                        and result['group'] == group['group']
                        and result['group_incarnation'] == group['incarnation']
                        and result['cell'] == f'Counter:{cell}' and result['value'] == expected,
                        f'voter check failed for cell {cell}, node {owner}, HTTP {code}')
                checked.append(dict(node=owner, member=member, cell=cell, value=expected,
                                    sequence=result['sequence']))
        return checked

    with ThreadPoolExecutor(max_workers=workers) as pool:
        return [row for batch in pool.map(audit, range(workers)) for row in batch]


def check_values(fleet, members, values, output, *, workers=1):
    checked = read_voters(fleet, members, values, workers=workers)
    require(len(checked) == 3*fleet.layout.total, 'incomplete voter audit')
    save_new(output, checked)
    print('verified', len(checked), 'voter reads and', sum(values), 'increments')


if __name__ == '__main__':
    verify(Path.cwd(), sys.argv[1])
