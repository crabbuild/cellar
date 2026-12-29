# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Drive a retained scale-in request against the isolated Counter lab.

Ingress is exclusively controlled by this runner. Departing containers have no
independent supervisor. Retain exited containers and disks as evidence.
"""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from threading import Event
import time

import raft_fleet_handoff as handoff
from raft_fleet import save_new, sync_existing
from raft_run import read_json, request, require


def node_id(node):
    return bytes([node] * 16).hex()


def confirm_exit(run, node, deadline):
    cid = run.report['containers'][node - 1]
    while time.monotonic() < deadline:
        info = json.loads(run.docker('inspect', cid))[0]
        labels = info['Config']['Labels']
        require(info['Id'] == cid and info['RestartCount'] == 0
                and info['HostConfig']['RestartPolicy']['Name'] == 'no'
                and labels.get('io.cellule.fleet.lab') == run.report['run_id']
                and labels.get('io.cellule.fleet.catalog') == run.report['bootstrap']['catalog']
                and labels.get('io.cellule.fleet.node') == node_id(node)
                and labels.get('io.cellule.fleet.boot-mode') == 'single-use',
                'provider identity or restart policy changed')
        state = info['State']
        if not state['Running']:
            require(state['Status'] == 'exited' and state['ExitCode'] == 0
                    and not state['OOMKilled'] and not state['Error'], 'unclean node exit')
            return {'node': node, 'container': cid, 'finished': state['FinishedAt']}
        time.sleep(.25)
    raise ValueError('provider exit unconfirmed')


def check_receipts(progress, victims):
    removed = progress['removed']
    require(progress['all_removed'] and progress['child'] is None
            and progress['placement']['converged']
            and [r['node_id'] for r in removed] == [node_id(n) for n in victims],
            'retirement did not cover the original departure set')
    for receipt in removed:
        require(receipt['phase'] == 'removed' and receipt['terminal']
                and receipt['catalog_id'] == progress['placement']['catalog_id']
                and receipt['closure_digest'] and receipt['stop_id']
                and receipt['checked_histories'] == receipt['total_histories'],
                'missing exact shutdown or inventory receipt')


def check_history(reply, group, cell):
    # Initial enrollment owns version one. The only workload here is a
    # single writer issuing unit increments against the original incarnation.
    require(reply['group'] == group['group'] and reply['group_incarnation'] == group['incarnation']
            and reply['cell'] == f'Counter:{cell}' and reply['incarnation'] == group['incarnation']
            and reply['sequence'] == reply['value'] + 1, 'wrong counter identity or logical version')


def counter(run, keep, cell, deadline, headers=None):
    path = f'/counters/{cell}'
    attempts = []
    failures = []
    start = time.monotonic_ns()
    while time.monotonic() < deadline:
        node = keep[len(attempts) % len(keep)]
        if headers is not None:
            require(time.time() * 1000 < int(headers['x-retry-until-ms']), 'counter retry horizon reached')
        try:
            code, reply = request(run.base(node), path if headers is None else path + '?delta=1',
                                  run.token, method='GET' if headers is None else 'POST',
                                  headers=headers or {'x-read-consistency': 'linearizable'},
                                  timeout=min(6, max(.01, deadline - time.monotonic())))
        except (TimeoutError, OSError) as error:
            code, reply = 0, {'error': type(error).__name__}
        end = time.monotonic_ns()
        attempts.append(code)
        if code == 200:
            layout = run.report['layout']
            group = layout['groups'][layout['cell_groups'][cell]]
            check_history(reply, group, cell)
            require(headers is None or reply['durability'] == 'quorum', 'wrong durability')
            return {'value': reply['value'], 'version': reply['version_token'], 'attempts': attempts,
                    'sequence': reply['sequence'], 'index': reply['index'],
                    'failures': failures, 'started_ns': start, 'finished_ns': end, 'ingress': keep[0],
                    'elapsed_ms': round((end - start) / 1e6, 3)}
        cause = reply.get('error', '') if isinstance(reply, dict) else ''
        failures.append({'node': node, 'status': code, 'cause': str(cause)[:512]})
        require(code in (0, 503, 504, 429), 'counter request refused')
        time.sleep(.1)
    raise ValueError(f'foreground deadline for cell {cell}, attempts {attempts}')


def command_id(run, key, cell, sequence):
    client = hashlib.sha256(f"{run.report['run_id']}:{key}:{cell}".encode()).hexdigest()[:32]
    return f'{client}:{sequence}'


def exact_intent(run, key, cell, sequence, path):
    sync_existing(path)
    headers = read_json(path)
    require(set(headers) == {'x-command-id', 'x-write-durability', 'x-retry-until-ms'}
            and headers['x-command-id'] == command_id(run, key, cell, sequence)
            and headers['x-write-durability'] == 'quorum',
            'retained counter intent differs from this command')
    return headers


def exercise(run, keep, key, cell, deadline, *, previous=None):
    """Sync exact commands before sending. A crash replays only the pending ID."""
    prefix = run.root / f'{key}-cell-{cell}'
    sequence = 1 if previous is None else previous + 1
    while (receipt := prefix.with_suffix(f'.{sequence}.receipt')).exists():
        require(previous is None, 'concurrent counter driver')
        sequence += 1
    intent = prefix.with_suffix(f'.{sequence}.intent')
    resumed = intent.exists()
    if not resumed:
        save_new(intent, {'x-command-id': command_id(run, key, cell, sequence), 'x-write-durability': 'quorum',
                          'x-retry-until-ms': str(int(time.time() * 1000) + 300000)})
    headers = exact_intent(run, key, cell, sequence, intent)
    require(int(headers['x-retry-until-ms']) > time.time() * 1000, 'pending counter retry window expired')
    write = counter(run, keep, cell, deadline, headers)
    read = counter(run, keep, cell, deadline)
    require(write['value'] == read['value'] == sequence, 'lost, duplicated or stale counter result')
    save_new(receipt, {'write': write, 'read': read, 'resumed': resumed})
    return sequence


def foreground(run, keep, key, initial, deadline, done):
    """A single writer keeps probing while a management RPC is awaiting a reply."""
    counters = initial.copy()
    while not done.is_set():
        for cell in range(len(counters)):
            if done.is_set():
                return counters
            require(time.monotonic() < deadline, 'foreground deadline')
            offset = (cell + counters[cell]) % len(keep)
            ingress = keep[offset:] + keep[:offset]
            counters[cell] = exercise(run, ingress, key, cell, deadline, previous=counters[cell])
            done.wait(.1)
    return counters


def overlap_report(root, key, initial, final, turns):
    """Only compare monotonic samples taken during this invocation."""
    calls = []
    for cell, last in enumerate(final):
        for sequence in range(initial[cell] + 1, last + 1):
            receipt = read_json(root / f'{key}-cell-{cell}.{sequence}.receipt')
            for kind in ('write', 'read'):
                sample = receipt[kind]
                calls.append((sample['started_ns'], sample['finished_ns'], kind, sample['ingress']))
    calls.sort()
    # Both streams are serial. A single slow request can span several turns.
    index = 0
    overlap = {'write': 0, 'read': 0}
    for start, end, kind, _ in calls:
        while index < len(turns) and turns[index][1] <= start:
            index += 1
        if index < len(turns) and turns[index][0] < end:
            overlap[kind] += 1
    return {'during_reconciliation': len(calls), 'overlapping_rpc': overlap,
            'pairs_per_cell': [b - a for a, b in zip(initial, final)],
            'ingress_nodes': sorted({n for _, _, _, n in calls}),
            'max_latency_ms': {kind: max(((b - a) / 1e6 for a, b, k, _ in calls if k == kind), default=None)
                               for kind in overlap}}


def verify_replicas(run, window, boots, counters, deadline):
    """Pin a final linearizable read to each member of each business cell."""
    layout = run.report['layout']
    voters = {node_id(n): n for n in boots}

    def check_boots():
        for n, boot in boots.items():
            status = run.status(n, deadline)
            require(status['revision'] == window['revision'] and status['state'] == 'Active'
                    and status['boot'] == boot, 'fleet changed during final counter verification')

    require(len(counters) == len(layout['cell_groups']) > 0, 'incomplete cell coverage')
    check_boots()
    reads = []
    for cell, value in enumerate(counters):
        ordinal = layout['cell_groups'][cell]
        group = layout['groups'][ordinal]
        members = window['memberships'][ordinal]
        require(len(members) == len(set(members.values())) == 3 and members.keys() <= voters.keys(),
                'missing distinct retained RF3 members')
        for voter, member in members.items():
            remaining = deadline - time.monotonic()
            require(remaining > 0, 'replica proof deadline')
            code, reply = request(run.base(voters[voter]), f'/counters/{cell}', run.token,
                                  headers={'x-read-consistency': 'linearizable',
                                           'x-query-members': str(member), 'x-query-attempt-ms': '5000'},
                                  timeout=min(6, remaining))
            require(code == 200 and reply['served_by'] == member and reply['value'] == value,
                    f'wrong final counter or voter for cell {cell}')
            check_history(reply, group, cell)
            reads.append({'node': voters[voter], 'member': member, 'cell': cell,
                          'index': reply['index'], 'value': value})
    check_boots()
    return reads


def verify_versions(run, keep, key, counters, deadline):
    """Replay each last command on another survivor, then check all original read floors."""
    def timeout():
        remaining = deadline - time.monotonic()
        require(remaining > 0, 'post-removal version verification deadline')
        return min(6, remaining)

    layout = run.report['layout']
    proofs = []
    for cell, count in enumerate(counters):
        group = layout['groups'][layout['cell_groups'][cell]]
        prefix = run.root / f'{key}-cell-{cell}'
        last = read_json(prefix.with_suffix(f'.{count}.receipt'))['write']
        intent = exact_intent(run, key, cell, count, prefix.with_suffix(f'.{count}.intent'))
        node = keep[(keep.index(last['ingress']) + 1) % len(keep)]
        require(int(intent['x-retry-until-ms']) > time.time() * 1000 + 6000,
                'insufficient retry window for final exact replay')
        code, replay = request(run.base(node), f'/counters/{cell}?delta=1', run.token, method='POST',
                               headers=intent, timeout=timeout())
        require(code == 200 and replay['durability'] == 'quorum' and replay['value'] == count
                and replay['sequence'] == last['sequence'] and replay['index'] == last['index'],
                f'original command result or commit index changed for cell {cell}')
        check_history(replay, group, cell)
        # Tokens are opaque. Exercise them as issued instead of comparing the
        # bytes of independently encoded versions of the same logical result.
        for sequence in range(1, count + 1):
            receipt = read_json(prefix.with_suffix(f'.{sequence}.receipt'))['write']
            node = keep[(cell + sequence) % len(keep)]
            code, reply = request(run.base(node), f'/counters/{cell}', run.token, timeout=timeout(),
                                  headers={'x-read-consistency': 'at-least', 'x-min-version': receipt['version']})
            require(code == 200 and reply['value'] == count and reply['sequence'] >= receipt['sequence'],
                    f'original version floor failed for cell {cell}, command {sequence}')
            check_history(reply, group, cell)
        proofs.append({'cell': cell, 'verified_floors': count, 'replayed_index': replay['index']})
    return proofs


def retry_report(root, key, counters):
    """Include failed attempts from completed commands across runner restarts."""
    failures = []
    resumed = []
    for cell, count in enumerate(counters):
        for sequence in range(1, count + 1):
            receipt = read_json(root / f'{key}-cell-{cell}.{sequence}.receipt')
            if receipt.get('resumed'):
                resumed.append({'cell': cell, 'sequence': sequence})
            for kind in ('write', 'read'):
                result = receipt[kind]
                require(result['value'] == sequence and result['attempts'][-1] == 200,
                        'invalid counter receipt')
                if len(result['attempts']) > 1:
                    failures.append({'cell': cell, 'sequence': sequence, 'kind': kind,
                                     'statuses': result['attempts'][:-1]})
    statuses = [read_json(path)['status'] for path in sorted(root.glob(f'{key}-turn-*.json'))]
    return {'completed_pairs': sum(counters), 'foreground_retries': failures, 'resumed': resumed,
            'management_turns': len(statuses), 'management_failures': [s for s in statuses if s != 200]}


def management_report(root, key, turns):
    """Observed milestones, never inferred movement commit timestamps."""
    events = []
    waits = {}
    burst = longest = 0
    previous = None
    started = turns[0][0]
    invocation = set(turns)
    samples = [read_json(path) for path in root.glob(f'{key}-turn-*.json')]
    for sample in sorted(samples, key=lambda s: s['started_ns']):
        if (sample['started_ns'], sample['finished_ns']) not in invocation:
            continue
        if sample['status'] != 200:
            burst += 1
            longest = max(longest, burst)
            continue
        burst = 0
        result = sample['response']
        placement, child = result['placement'], result['child'] or {}
        blocker = child.get('blocker')
        if blocker:
            reason = blocker['stage'] + '/' + blocker['reason']
            waits[reason] = waits.get(reason, 0) + 1
        state = (placement['phase'], placement['admitted_movements'], child.get('phase'),
                 child.get('checked_histories'), len(result['removed']))
        if state != previous:
            events.append({'elapsed_ms': (sample['finished_ns'] - started) / 1e6,
                           'placement': state[0], 'admitted': state[1], 'phase': state[2],
                           'checked': state[3], 'removed': state[4]})
            previous = state
    return {'milestones': events, 'waiting': waits, 'max_consecutive_failures': longest}


def record_handoff(run, key, old, deadline, done):
    observation = handoff.watch(run, old, deadline, done)
    save_new(run.root / f'{key}-witness.json', observation)
    return observation


def execute(run, keep, *, require_leader=False):
    count = run.policy['nodes']
    nodes = list(range(1, count + 1))
    require(count in (5, 6) and set(keep) < set(nodes) and not run.report.get('workload_profile'),
            'online scale-in requires an isolated five- or six-node Counter fleet')
    victims = [n for n in nodes if n not in keep]
    key = 'retire-' + '-'.join(map(str, keep))
    path = run.root / f'{key}.json'
    deadline = time.monotonic() + 900
    resumed = path.exists()
    require(not require_leader or (count == 5 and len(victims) == 1 and not resumed),
            'handoff requires one departure from a fresh five-node run')
    if require_leader:
        # Refuse the wrong target before installing origins, persisting a plan
        # or writing any counters. Check again after warm-up before movement.
        handoff.departing_leader(run, victims[0], deadline)
    if count == 5 and not resumed:
        run.install_origins(nodes)
    run.command(1, key + '-start', lambda: {'action': 'StartTopology'})
    if not path.exists():
        before = run.placement(deadline, keep=nodes)
        boots = {}
        for node in nodes:
            status = run.status(node, deadline)
            require(status['state'] == 'Active' and status['boot'] == read_json(
                run.root / f'node-{node}.json')['boot'], 'original active boot required')
            boots[str(node)] = status['boot']
        snapshot = run.status(1, deadline)['topology']
        require(snapshot['active'] is None and snapshot['placement']['operation_id'] == before['operation_id'],
                'governing placement changed')
        operation = hashlib.sha256(f"{run.report['run_id']}:{key}".encode()).hexdigest()[:32]
        save_new(path, {'boots': boots, 'body': {'action': 'AdvanceScaleIn', 'request': {
            'catalog_id': snapshot['catalog_id'], 'operation_id': operation,
            'expected_revision': snapshot['observed_revision'], 'keep': [node_id(n) for n in keep],
            'policy': run.policy['resources']['placement']}}})
    sync_existing(path)
    intent = read_json(path)
    body = intent['body']
    plan = body['request']
    require(plan['keep'] == [node_id(n) for n in keep] and body['action'] == 'AdvanceScaleIn'
            and plan['catalog_id'] == run.report['bootstrap']['catalog'], 'retained target differs')
    cells = range(run.policy['cells'])
    initial = [exercise(run, keep, key, cell, deadline) for cell in cells]
    done = Event()
    turns = []
    old = handoff.departing_leader(run, victims[0], deadline) if require_leader else None
    if old:
        save_new(run.root / f'{key}-leader.json', old)
    with ThreadPoolExecutor(max_workers=2) as pool:
        if old:
            witness = pool.submit(record_handoff, run, key, old, deadline, done)
        probe = pool.submit(foreground, run, keep, key, initial, deadline, done)
        try:
            result = reconcile(run, key, body, victims, deadline, turns, probe)
            exits = [confirm_exit(run, n, deadline) for n in victims]
        finally:
            done.set()
        final = probe.result()
    load = overlap_report(run.root, key, initial, final, turns)
    boots = {n: intent['boots'][str(n)] for n in keep}
    windows = run.verify_placement(result['placement'], keep, deadline, required_boots=boots)
    leadership = None
    if old:
        observed = witness.result()
        layout = run.report['layout']
        members = windows[-1]['memberships'][layout['cell_groups'][old['cell']]]
        new = handoff.final_leader(run, old, members, deadline)
        leadership = {'original': old, 'witness': observed, 'final': new,
                      'coverage': handoff.coverage(run.root, key, layout, old, observed, new, initial, final, turns)}
    counters = [exercise(run, keep, key, cell, deadline, previous=final[cell]) for cell in cells]
    versions = verify_versions(run, keep, key, counters, deadline)
    reads = verify_replicas(run, windows[-1], boots, counters, deadline)
    attempts = retry_report(run.root, key, counters)
    management = management_report(run.root, key, turns)
    report = run.root / f'{key}-complete-{time.time_ns()}.json'
    failures = []
    if leadership and not leadership['coverage']:
        failures.append('leadership change under load not established')
    if attempts['foreground_retries']:
        failures.append('foreground retries observed')
    if resumed or attempts['resumed']:
        failures.append('interrupted or repeated run')
    if (not all(load['overlapping_rpc'].values()) or not all(load['pairs_per_cell'])
            or load['ingress_nodes'] != sorted(keep)):
        failures.append('insufficient foreground coverage during reconciliation')
    save_new(report, {'progress': result, 'exits': exits, 'windows': windows, 'counters': counters,
                      'versions': versions, 'replica_reads': reads, 'attempts': attempts, 'load': load,
                      'leadership': leadership, 'management': management, 'continuity_failures': failures})
    print(f'RF3 retirement and final values verified in {report}', flush=True)
    require(not failures, 'strict continuity failed, ' + ', '.join(failures))


def reconcile(run, key, body, victims, deadline, turns, probe):
    plan = body['request']
    previous = None
    while time.monotonic() < deadline:
        if probe.done():
            probe.result()
            raise ValueError('foreground worker exited before retirement')
        start = time.monotonic_ns()
        try:
            code, result = request(run.base(1), '/fleet', run.token, method='POST', body=body,
                                   timeout=min(32, max(.01, deadline - time.monotonic())))
        except (TimeoutError, OSError):
            code, result = 0, {'error': 'unknown transport outcome'}
        end = time.monotonic_ns()
        turns.append((start, end))
        save_new(run.root / f'{key}-turn-{time.time_ns()}.json',
                 {'status': code, 'response': result, 'started_ns': start, 'finished_ns': end})
        if code == 200:
            placement = result['placement']
            require(placement['operation_id'] == plan['operation_id'] and placement['keep'] == plan['keep']
                    and placement['catalog_id'] == plan['catalog_id'], 'wrong parent operation')
            if result['all_removed']:
                check_receipts(result, victims)
                return result
            child = result['child'] or {}
            state = (placement['phase'], placement['admitted_movements'], child.get('phase'),
                     child.get('checked_histories'), child.get('blocker'))
        else:
            require(code in (0, 503), 'management command rejected')
            state = ('unconfirmed', result.get('error'))
        if state != previous:
            print(state, flush=True)
            previous = state
        time.sleep(.5)
    raise ValueError('scale-in deadline, retained exact request for reconciliation')
