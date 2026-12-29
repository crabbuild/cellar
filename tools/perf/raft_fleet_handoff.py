# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Read-only evidence of a leadership change in the five-node RF3 lab."""

import time

from raft_run import read_json, request, require


def sample(run, node, cell, deadline):
    remaining = deadline - time.monotonic()
    require(remaining > 0, 'handoff observation deadline')
    group = run.report['layout']['groups'][run.report['layout']['cell_groups'][cell]]
    start = time.monotonic_ns()
    try:
        code, view = request(run.base(node), f'/admin/{cell}', run.token, timeout=min(1, remaining))
    except OSError:
        return None
    if code == 503:
        return None
    require(code == 200 and view['node'] == node and view['cell'] == cell
            and view['group'] == group['group'] and view['group_incarnation'] == group['incarnation'],
            'unexpected handoff observation identity')
    if not view['registered']:
        return None
    replication = view.get('replication') or {}
    learners = [m['member'] for m in replication.get('members', []) if not m['voter']]
    return {**{k: view[k] for k in ('node', 'cell', 'group', 'group_incarnation', 'role', 'leader',
                                     'ready', 'term', 'applied', 'committed', 'voters')},
            'learners': learners, 'started_ns': start, 'finished_ns': time.monotonic_ns()}


def departing_leader(run, victim, deadline):
    layout = run.report['layout']
    for ordinal, group in enumerate(layout['groups']):
        if victim not in group['voters']:
            continue
        cell = layout['cell_groups'].index(ordinal)
        old = sample(run, victim, cell, deadline)
        if old and old['role'] == 'Leader' and old['ready'] and old['leader'] == victim:
            require(sorted(old['voters']) == sorted(group['voters']), 'expected initial RF3 voters')
            return old
    raise ValueError('departure set has no confirmed ready leader')


def watch(run, old, deadline, done):
    """An original surviving voter witnesses the change independently of ingress."""
    witness = next(node for node in old['voters'] if node != old['node'])
    last = seeding = after = successor = None
    missed = 0
    while not done.is_set():
        view = sample(run, witness, old['cell'], deadline)
        if view is None:
            missed += 1
        elif after is None and view['leader'] == old['leader'] and view['term'] == old['term']:
            last = view
            # An unrelated election while another group moves cannot qualify
            # the removal of an active leader. Require a learner on this group.
            if seeding is None:
                current = sample(run, old['node'], old['cell'], deadline)
                if (current and current['ready'] and current['role'] == 'Leader'
                        and current['leader'] == old['leader']
                        and current['term'] == old['term'] and current.get('learners')):
                    seeding = current
        elif view['leader'] and view['leader'] != old['leader'] and view['term'] > old['term']:
            # Preserve the first observed election. A later leader change
            # cannot retroactively prove a handoff before joint consensus.
            if after is None:
                after = view
            if (not seeding or after['leader'] not in old['voters']
                    or view['term'] != after['term'] or view['leader'] != after['leader']):
                break
            # The initial RF3 fleet has one member per node with matching IDs.
            # The new learner does not use that mapping.
            candidate = view if witness == view['leader'] else sample(run, view['leader'], old['cell'], deadline)
            if candidate and candidate['ready'] and candidate['role'] == 'Leader':
                successor = candidate
                break
        done.wait(.1 if seeding else .25)
    return {'seeding': seeding, 'before': last, 'after': after, 'successor': successor, 'missed': missed}


def final_leader(run, old, members, deadline):
    for node_id, member in members.items():
        node = bytes.fromhex(node_id)[0]
        require(bytes([node] * 16).hex() == node_id and node != old['node'],
                'unexpected survivor node identity')
        view = sample(run, node, old['cell'], deadline)
        if view and view['role'] == 'Leader' and view['ready']:
            require(view['leader'] == member and member != old['leader']
                    and sorted(view['voters']) == sorted(members.values())
                    and view['term'] > old['term'] and view['applied'] >= old['committed'],
                    'unexpected successor term, membership or applied index')
            return view
    raise ValueError('no ready leader on the final quorum')


def coverage(root, key, layout, old, observed, final, initial, counters, turns):
    """Bracket the election with completed write/read pairs on the moving group."""
    before, after = observed['before'], observed['after']
    seeding = observed['seeding']
    if (not seeding or not before or not after or before['started_ns'] < turns[0][0]
            or seeding['started_ns'] < turns[0][0] or seeding['finished_ns'] > after['started_ns']
            or after['finished_ns'] > turns[-1][1]):
        return None
    if set(seeding['voters']) != set(old['voters']) or len(seeding['learners']) != 1 or (
            set(seeding['learners']) != set(final['voters']) - set(old['voters'])):
        return None
    require(after['term'] <= final['term'] and
            (after['term'] != final['term'] or after['leader'] == final['leader']),
            'inconsistent successor observations')
    successor = observed['successor']
    if (not successor or after['leader'] not in set(old['voters']) & set(final['voters'])
            or successor['node'] != after['leader'] or successor['leader'] != after['leader']
            or successor['term'] != after['term'] or not successor['ready'] or successor['role'] != 'Leader'
            or set(successor['voters']) != set(old['voters']) or successor['learners'] != seeding['learners']
            or successor['applied'] < seeding['applied']):
        return None
    pairs = []
    for cell, group in enumerate(layout['cell_groups']):
        if group != layout['cell_groups'][old['cell']]:
            continue
        for sequence in range(initial[cell] + 1, counters[cell] + 1):
            receipt = read_json(root / f'{key}-cell-{cell}.{sequence}.receipt')
            start, end = receipt['write']['started_ns'], receipt['read']['finished_ns']
            if turns[0][0] <= start and end <= turns[-1][1]:
                pairs.append((start, end))
    left = [end for _, end in pairs if end <= before['started_ns']]
    right = [start for start, _ in pairs if start >= after['finished_ns']]
    if not left or not right:
        return None
    return {'pairs_before': len(left), 'pairs_after': len(right),
            'bracket_ms': (min(right) - max(left)) / 1e6,
            'observation_window_ms': (after['finished_ns'] - before['started_ns']) / 1e6}
