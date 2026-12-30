# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Check elections and quorum writes during one externally controlled voter outage."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import hashlib
from pathlib import Path
import sys
import time

from density import DenseFleet, NODES
from endurance import audit, drain, observe, stable
from fleet import node_id, read_json, request, require, save_new


def leaders(rows, members, absent=None):
    result = {}
    for row in rows:
        if row['ready']:
            ordinal = row['ordinal']
            require(ordinal not in result and row['node'] != absent
                    and members[ordinal][node_id(row['node'])] == row['leader'],
                    'conflicting leader observations')
            result[ordinal] = row
    require(len(result) == len(members), 'missing ready leader')
    return [result[i] for i in range(len(members))]


def prepare(fleet, members, prior='endurance'):
    rows = leaders(observe(fleet, members), members)
    counts = Counter(row['node'] for row in rows)
    # Node one coordinates placement checks and stays online.
    node = max(NODES[1:], key=lambda n: counts[n])
    require(counts[node] > 0, 'no leader to fail over')
    values = read_json(fleet.root/f'{prior}.metrics')['values']
    save_new(fleet.root/'outage.plan', dict(node=node, leaders=rows, values=values))
    print('pause node', node, 'leaders', counts[node], flush=True)


def check_elections(previous, current, absent):
    moved = 0
    require(len(previous) == len(current), 'missing leader')
    for before, after in zip(previous, current):
        require(before['cell'] == after['cell'] and after['node'] != absent
                and after['applied'] >= before['applied'], 'stale leader')
        if before['node'] == absent:
            require(after['term'] > before['term'], 'missing election')
            moved += 1
    require(moved > 0, 'no leader affected')
    return moved


def probe(fleet, members):
    plan = read_json(fleet.root/'outage.plan')
    node = plan['node']
    values = plan['values']
    previous = plan['leaders']
    current = leaders(observe(fleet, members, absent=node), members, absent=node)
    moved = check_elections(previous, current, node)
    until = int(time.time()*1000)+300000
    commands = {r['cell']: hashlib.sha256(
        f"{fleet.policy['owner']}:outage:{r['cell']}".encode()).hexdigest()[:32]+':1'
        for r in current}
    save_new(fleet.root/'outage.started', dict(commands=commands, retry_until_ms=until,
                                              leaders=current, previous=values))

    def pair(row):
        cell, leader = row['cell'], row['node']
        group = fleet.layout.group(cell)
        path = f'/counters/{cell}'
        headers = {'x-command-id': commands[cell], 'x-write-durability': 'quorum',
                   'x-retry-until-ms': str(until)}
        code, result = request(fleet.base(leader), path+'?delta=1', fleet.token,
                               method='POST', headers=headers)
        require(code == 200 and result['cell'] == f'Counter:{cell}' and result['durability'] == 'quorum'
                and result['group'] == group['group'] and result['value'] == values[cell]+1,
                f'unresolved mutation for cell {cell}, HTTP {code}')
        save_new(fleet.root/f'outage-{cell}.receipt', result)
        values[cell] += 1
        follower = next(n for n in NODES if n not in (leader, node)
                        and node_id(n) in members[row['ordinal']])
        member = members[row['ordinal']][node_id(follower)]
        code, result = request(fleet.base(follower), path, fleet.token,
                               headers={'x-read-consistency': 'linearizable',
                                        'x-query-members': str(member), 'x-query-attempt-ms': '5000'})
        require(code == 200 and result['served_by'] == member and result['value'] == values[cell]
                and result['cell'] == f'Counter:{cell}' and result['group'] == group['group']
                and result['group_incarnation'] == group['incarnation'], f'follower mismatch for {cell}')

    start = time.monotonic()
    with ThreadPoolExecutor(5) as pool:
        for offset in range(0, len(current), 5):
            list(pool.map(pair, current[offset:offset+5]))
    result = dict(moved=moved, pairs=len(current), elapsed_s=round(time.monotonic()-start, 3))
    save_new(fleet.root/'outage.metrics', dict(values=values, **result))
    print(result, flush=True)


if __name__ == '__main__':
    fleet = DenseFleet(Path.cwd())
    placement = read_json(fleet.root/'dense.placement')
    members = placement['windows'][-1]['memberships']
    action = sys.argv[1]
    if action == 'probe':
        probe(fleet, members)
    else:
        stable(fleet, placement)
        if action == 'prepare':
            prepare(fleet, members)
        elif action == 'audit':
            audit(fleet, members, 'outage')
        elif action in ('survivor-audit', 'survivor-drain'):
            plan = read_json(fleet.root/'outage.plan')
            node = plan['node']
            require(read_json(fleet.root/'outage.metrics')['pairs'] == len(members),
                    'incomplete outage probe')

            def confirm(rows):
                check_elections(plan['leaders'], leaders(rows, members, node), node)

            if action == 'survivor-drain':
                drain(fleet, members, absent=node, validate=confirm)
            else:
                confirm(observe(fleet, members, node))
                audit(fleet, members, 'outage', absent=node)
        else:
            raise ValueError('unknown action')
        stable(fleet, placement)
