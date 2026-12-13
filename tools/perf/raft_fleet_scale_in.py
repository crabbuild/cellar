# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Drive a retained scale-in request against the isolated Counter lab.

Ingress is exclusively controlled by this runner. Departing containers have no
independent supervisor. Retain exited containers and disks as evidence.
"""
import hashlib
import json
import time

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
                and labels.get('io.cellar.fleet.lab') == run.report['run_id']
                and labels.get('io.cellar.fleet.catalog') == run.report['bootstrap']['catalog']
                and labels.get('io.cellar.fleet.node') == node_id(node)
                and labels.get('io.cellar.fleet.boot-mode') == 'single-use',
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


def counter(run, keep, cell, deadline, headers=None):
    path = f'/counters/{cell}'
    attempts = []
    failures = []
    start = time.monotonic()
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
        attempts.append(code)
        if code == 200:
            layout = run.report['layout']
            group = layout['groups'][layout['cell_groups'][cell]]
            require(reply['group'] == group['group'] and reply['group_incarnation'] == group['incarnation']
                    and (headers is None or reply['durability'] == 'quorum'), 'wrong history or durability')
            return {'value': reply['value'], 'version': reply['version_token'], 'attempts': attempts,
                    'failures': failures, 'elapsed_ms': round(1000 * (time.monotonic() - start), 3)}
        cause = reply.get('error', '') if isinstance(reply, dict) else ''
        failures.append({'node': node, 'status': code, 'cause': str(cause)[:512]})
        require(code in (0, 503, 504, 429), 'counter request refused')
        time.sleep(.1)
    raise ValueError(f'foreground deadline for cell {cell}, attempts {attempts}')


def exercise(run, keep, key, cell, deadline):
    """Sync exact commands before sending. A crash replays only the pending ID."""
    prefix = run.root / f'{key}-cell-{cell}'
    sequence = 1
    while (receipt := prefix.with_suffix(f'.{sequence}.receipt')).exists():
        sequence += 1
    intent = prefix.with_suffix(f'.{sequence}.intent')
    resumed = intent.exists()
    if not resumed:
        client = hashlib.sha256(f"{run.report['run_id']}:{key}:{cell}".encode()).hexdigest()[:32]
        save_new(intent, {'x-command-id': f'{client}:{sequence}', 'x-write-durability': 'quorum',
                          'x-retry-until-ms': str(int(time.time() * 1000) + 300000)})
    sync_existing(intent)
    headers = read_json(intent)
    require(int(headers['x-retry-until-ms']) > time.time() * 1000, 'pending counter retry window expired')
    write = counter(run, keep, cell, deadline, headers)
    read = counter(run, keep, cell, deadline)
    require(write['value'] == read['value'] == sequence, 'lost, duplicated or stale counter result')
    save_new(receipt, {'write': write, 'read': read, 'resumed': resumed})
    return sequence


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
            require(code == 200 and reply['served_by'] == member and reply['value'] == value
                    and reply['group'] == group['group'] and reply['group_incarnation'] == group['incarnation'],
                    f'wrong final counter, history or voter for cell {cell}')
            reads.append({'node': voters[voter], 'member': member, 'cell': cell,
                          'index': reply['index'], 'value': value})
    check_boots()
    return reads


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


def execute(run, keep):
    count = run.policy['nodes']
    nodes = list(range(1, count + 1))
    require(count in (5, 6) and set(keep) < set(nodes) and not run.report.get('workload_profile'),
            'online scale-in requires an isolated five- or six-node Counter fleet')
    victims = [n for n in nodes if n not in keep]
    key = 'retire-' + '-'.join(map(str, keep))
    path = run.root / f'{key}.json'
    deadline = time.monotonic() + 900
    if count == 5 and not path.exists():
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
    for cell in cells:
        exercise(run, keep, key, cell, deadline)
    turns = 0
    previous = None
    while time.monotonic() < deadline:
        try:
            code, result = request(run.base(1), '/fleet', run.token, method='POST', body=body,
                                   timeout=min(32, max(.01, deadline - time.monotonic())))
        except (TimeoutError, OSError):
            code, result = 0, {'error': 'unknown transport outcome'}
        save_new(run.root / f'{key}-turn-{time.time_ns()}.json', {'status': code, 'response': result})
        if code == 200:
            placement = result['placement']
            require(placement['operation_id'] == plan['operation_id'] and placement['keep'] == plan['keep']
                    and placement['catalog_id'] == plan['catalog_id'], 'wrong parent operation')
            if result['all_removed']:
                check_receipts(result, victims)
                break
            child = result['child'] or {}
            state = (placement['phase'], placement['admitted_movements'], child.get('phase'),
                     child.get('checked_histories'), child.get('blocker'))
        else:
            require(code in (0, 503), 'management command rejected')
            state = ('unconfirmed', result.get('error'))
        if state != previous:
            print(state, flush=True)
            previous = state
        exercise(run, keep, key, turns % len(cells), deadline)
        turns += 1
        time.sleep(.5)
    else:
        raise ValueError('scale-in deadline, retained exact request for reconciliation')
    exits = [confirm_exit(run, n, deadline) for n in victims]
    boots = {n: intent['boots'][str(n)] for n in keep}
    windows = run.verify_placement(placement, keep, deadline, required_boots=boots)
    counters = [exercise(run, keep, key, cell, deadline) for cell in cells]
    reads = verify_replicas(run, windows[-1], boots, counters, deadline)
    attempts = retry_report(run.root, key, counters)
    report = run.root / f'{key}-complete-{time.time_ns()}.json'
    save_new(report, {'progress': result, 'exits': exits, 'windows': windows, 'counters': counters,
                      'replica_reads': reads, 'attempts': attempts})
    print(f'RF3 retirement and final values verified in {report}', flush=True)
    require(not attempts['foreground_retries'] and not attempts['resumed'],
            'foreground retries or incomplete attempts observed, strict continuity failed')
