# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Measure log retention during and after the five-node dense counter workload."""
from concurrent.futures import ThreadPoolExecutor, wait
from pathlib import Path
import json
import sys
import time

from density import DenseFleet, NODES
from fleet import node_id, read_json, request, require, save_new
from measure import run
from verify import read_voters

# Match RaftHostOptions::checkpoint_entries for the EC2 counter.
INTERVAL = 256


def observe(fleet, members, absent=None):
    """One observation per physical voter, from a representative of each group."""
    require(len(members) == len(fleet.layout.groups), 'missing group')
    cells = [fleet.layout.assignment.index(i) for i in range(len(members))]

    def host(node):
        rows = []
        for ordinal, cell in enumerate(cells):
            group = fleet.layout.group(cell)
            expected = members[ordinal]
            if node_id(node) not in expected:
                continue
            code, r = request(fleet.base(node), f'/admin/{cell}', fleet.token)
            require(code == 200, f'admin observation failed for node {node}, group {ordinal}, HTTP {code}')
            require(r['registered'] and r['node'] == node
                    and r['group'] == group['group'] and r['group_incarnation'] == group['incarnation']
                    and r['group_ordinal'] == ordinal, 'replica changed')
            if r['role'] == 'Leader':
                require(sorted(r['voters']) == sorted(expected.values()), 'voter set changed')
            archive = r['archive']
            require(archive is not None and not archive['stopped'], 'archive unavailable')
            rows.append(dict(node=node, ordinal=ordinal, cell=cell, leader=r['leader'], term=r['term'],
                             ready=r['ready'], applied=r['applied'], committed=r['committed'],
                             persisted=r['persisted'], checkpoint=r['checkpoint'],
                             archived=r['archived'] or 0, error=archive['error'] is not None))
        return rows

    with ThreadPoolExecutor(len(NODES)) as pool:
        return [row for data in pool.map(host, [n for n in NODES if n != absent]) for row in data]


def expected_voters(members, absent):
    require(absent is None or absent in NODES, 'invalid absent voter')
    known = {node_id(n) for n in NODES}
    require(all(len(g) == len(set(g.values())) == 3 and set(g) <= known for g in members),
            'incomplete RF3 placement')
    if absent is None:
        return members
    missing = node_id(absent)
    require(any(missing in group for group in members), 'absent voter owns no groups')
    return [{k: v for k, v in g.items() if k != missing} for g in members]


def summarize(rows, members, absent=None):
    groups = [[] for _ in members]
    debts = dict.fromkeys((n for n in NODES if n != absent), 0)
    for r in rows:
        require(0 < r['checkpoint'] <= r['applied'] <= r['persisted'], 'invalid log positions')
        require(r['node'] in debts and 0 <= r['ordinal'] < len(groups), 'unexpected replica')
        groups[r['ordinal']].append(r)
        debts[r['node']] += r['persisted'] - r['checkpoint']
    for group, expected in zip(groups, expected_voters(members, absent)):
        require(len(expected) == len(group) and
                {node_id(r['node']) for r in group} == set(expected), 'incomplete RF3 sample')
    return dict(positions_per_node=list(debts.values()),
                max_gap=max(r['persisted'] - r['checkpoint'] for r in rows),
                due=sum(r['persisted'] - r['checkpoint'] >= INTERVAL for r in rows),
                checkpoints=sum(r['checkpoint'] > 1 for r in rows),
                archive_current=sum(r['archived'] == r['applied'] for r in rows),
                errors=sum(r['error'] for r in rows),
                settled_groups=sum(len({r[k] for r in group for k in
                                        ('applied', 'committed', 'persisted', 'archived')}) == 1
                                   for group in groups))


def stable(fleet, placement):
    state = fleet.status(1)
    topology = state['topology']
    require(state['revision'] == placement['windows'][-1]['revision']
            and topology['active'] is None and topology['placement']['converged']
            and topology['placement']['operation_id'] == placement['operation']['operation_id'],
            'placement changed')


def snapshot(fleet, members, name, start, *, absent=None, validate=None):
    rows = observe(fleet, members, absent)
    if validate:
        validate(rows)
    report = dict(elapsed_s=round(time.monotonic()-start, 3), **summarize(rows, members, absent))
    save_new(fleet.root/f'{name}.sample', dict(report=report, replicas=rows))
    print(name, json.dumps(report), flush=True)
    return report


def endurance(fleet, members):
    prior = read_json(fleet.root/'steady.metrics')
    values = prior['values']
    require(min(values) >= 1 and sum(values) == len(values)+prior['mutate']['count'],
            'expected a complete sweep followed by steady load')
    timed_window(fleet, members, values, 'endurance')


def timed_window(fleet, members, values, phase):
    seconds = 1200
    interval = .4
    fleet.record_usage(phase)
    save_new(fleet.root/f'{phase}.started', dict(seconds=seconds, expected=values,
                                               pair_interval_s=interval))
    snapshot(fleet, members, f'{phase}-initial', time.monotonic())

    def measure():
        result = run(fleet, phase, seconds, values, members, pair_interval_s=interval,
                     failure_path=fleet.root/f'{phase}.unresolved')
        # Preserve the acknowledgment ledger even if a concurrent sample fails.
        save_new(fleet.root/f'{phase}.metrics', result)
        return result

    start = time.monotonic()
    with ThreadPoolExecutor(1) as pool:
        work = pool.submit(measure)
        samples = []
        for i in range(1, seconds//60):
            done, _ = wait([work], timeout=max(0, start+60*i-time.monotonic()))
            if done:
                break
            samples.append(snapshot(fleet, members, f'{phase}-load-{i}', start))
        result = work.result()
    final = result.pop('values')
    require(result['elapsed_s'] >= seconds and
            result['read']['count'] == result['mutate']['count'] == sum(final)-sum(values)
            and len(samples) == seconds//60-1, 'incomplete timed window')
    print(json.dumps(result), flush=True)
    snapshot(fleet, members, f'{phase}-final', start)
    fleet.record_usage(f'after-{phase}')


def drain(fleet, members, *, absent=None, validate=None):
    prefix = 'drain' if absent is None else 'survivor-drain'
    start = time.monotonic()
    for i in range(100):
        report = snapshot(fleet, members, f'{prefix}-{i}', start, absent=absent, validate=validate)
        if report['settled_groups'] == len(members) and not report['due'] and not report['errors']:
            save_new(fleet.root/f'{prefix}.complete', report)
            return
        time.sleep(30)
    raise TimeoutError('archive or checkpoint backlog remains')


def audit(fleet, members, phase, *, absent=None):
    ledger = read_json(fleet.root/f'{phase}.metrics')['values']
    expected = expected_voters(members, absent)
    rows = read_voters(fleet, expected, ledger, workers=20)
    sequences = {}
    seen = set()
    for r in rows:
        seen.add((r['cell'], r['node']))
        require(sequences.setdefault(r['cell'], r['sequence']) == r['sequence'], 'voters disagree')
    count = sum(len(expected[i]) for i in fleet.layout.assignment)
    require(len(seen) == len(rows) == count and len(sequences) == len(ledger), 'incomplete audit')
    suffix = 'verified' if absent is None else 'survivors.verified'
    save_new(fleet.root/f'{phase}.{suffix}', rows)
    print(suffix, len(rows), 'voter reads and', sum(ledger), 'increments')


if __name__ == '__main__':
    fleet = DenseFleet(Path.cwd())
    placement = read_json(fleet.root/'dense.placement')
    members = placement['windows'][-1]['memberships']
    stable(fleet, placement)
    phase = sys.argv[1]
    if phase == 'audit':
        audit(fleet, members, 'endurance')
    else:
        {'endurance': endurance, 'drain': drain}[phase](fleet, members)
    stable(fleet, placement)
