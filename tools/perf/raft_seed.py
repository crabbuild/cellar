# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Bounded receipt recovery for a timed-out initialization before load."""

import hashlib
import time
from raft_groups import profile_layout
from raft_topology import verify_reply
from raft_workload import Ledger, input_digest, model
from workload_recovery import read_events, require, stable_receipt


def seed_timeout(status, reply):
    return (status == 503 and isinstance(reply, dict) and reply.get('ambiguous') is True
            and reply.get('error') == 'Failed(Runtime(DeadlineExceeded))')


def check_receipt(reply, original, report):
    cell = original['cell']
    verify_reply(reply, cell, profile_layout(report['profile']))
    expected, changed = model(None, original['input'])
    require(reply['sequence'] == 2 and reply['changed'] is changed and reply['state'] == expected
            and reply['durability'] == report['profile']['durability'], 'recovered seed result differs')


def check_original(original, report):
    profile = report['profile']
    cell = original['cell']
    identity = hashlib.sha256(f"{report['run_id']}:{cell}".encode()).hexdigest()[:32] + ':1'
    require(report['scenario'] == 'healthy' and not profile.get('sustained')
            and profile['durability'] == 'quorum' and profile['read_consistency'] == 'at-least'
            and profile.get('cell_schedule') == 'balanced'
            and original['input'] == {'kind': 'initialize', 'database_bytes': profile['database_bytes'][cell % len(profile['database_bytes'])]}
            and original['command_id'] == identity and input_digest(original['input']) == original['input_sha256'],
            'invalid seed recovery scope')


def verify_attempts(rows, original, report):
    check_original(original, report)
    cell = original['cell']
    profile = report['profile']
    require(len(rows) == 6 and [r['order'] for r in rows] == list(range(1, 7))
            and rows[0]['event'] == 'timeout' and seed_timeout(rows[0]['status'], rows[0]['response']),
            'incomplete seed recovery evidence')
    receipts = []
    for n in (1, 2):
        start, end = rows[2*n-1:2*n+1]
        require(start['event'] == 'invoke' and start['invocation'] == original
                and end['event'] == 'complete' and end['status'] == 200
                and start['wall_ms'] <= end['sent_ms']
                and end['sent_ms'] + profile['timing']['request_timeout_ms'] + 1000 < original['retry_until_ms'],
                'seed retry identity or deadline changed')
        check_receipt(end['response'], original, report)
        receipts.append(end['response'])
    first, second = receipts
    require(stable_receipt(first, report) == stable_receipt(second, report), 'seed receipt changed')
    read = rows[5]
    voter = profile_layout(profile).members(cell, profile['topology']['nodes'])[1]
    require(read['event'] == 'follower' and read['status'] == 200 and read['minimum'] == first['version_token'],
            'missing seed follower confirmation')
    reply = read['response']
    verify_reply(reply, cell, profile_layout(profile))
    require(reply['served_by'] == voter and reply['state'] == first['state']
            and reply['index'] >= first['index'] and reply['sequence'] == first['sequence'],
            'seed follower differs')
    return first


def wait_for_seed_leader(cell, balance, retry_until_ms, budget_ms, wall):
    """Use the startup placement loop only while initialization is paused.

    A timed-out producer can overlap an election. Never spend either receipt
    request while the assigned leader is unavailable. Recheck after the
    probe, which may have waited on a leadership transfer.
    """
    end = time.monotonic() + 30
    probes = 0
    while time.monotonic() < end and int(wall()*1000) + budget_ms < retry_until_ms:
        probes += 1
        if balance(cell):
            if time.monotonic() < end and int(wall()*1000) + budget_ms < retry_until_ms:
                return probes
            break
        time.sleep(0.25)
    raise ValueError('seed leadership unavailable within original deadline')


def recover_seed(root, report, original, failed, send, *, balance, wall=time.time):
    """Recover once, confirm the identical receipt, then pin the assigned follower.

    This can either observe the original commit or execute an absent command.
    No subsequent cell or measured operation can start before confirmation.
    """
    check_original(original, report)
    status, reply = failed
    require(seed_timeout(status, reply), 'only an ambiguous seed deadline can be recovered')
    cell = original['cell']
    profile = report['profile']
    path = root / f'seed-recovery-{cell}.jsonl'
    ledger = Ledger(path)
    try:
        ledger.append(dict(event='timeout', status=status, response=reply))
        budget = profile['timing']['request_timeout_ms'] + 1000
        headers = {k: original[k] for k in ('command_id', 'retry_until_ms')}
        for attempt in (1, 2):
            probes = wait_for_seed_leader(cell, balance, original['retry_until_ms'], (3 - attempt) * budget, wall)
            began = int(wall()*1000)
            ledger.append(dict(event='invoke', invocation=original, wall_ms=began, placement_probes=probes))
            sent = int(wall()*1000)
            require(began <= sent and sent + budget < headers['retry_until_ms'],
                    'seed retry cannot fit original deadline')
            code, receipt = send(cell, 'command', original['input'], headers)
            ledger.append(dict(event='complete', status=code, response=receipt, sent_ms=sent))
            require(code == 200, 'seed receipt remains unresolved')
            check_receipt(receipt, original, report)
            if attempt == 1:
                first = receipt
            else:
                require(stable_receipt(first, report) == stable_receipt(receipt, report), 'seed receipt changed')
        voter = profile_layout(profile).members(cell, profile['topology']['nodes'])[1]
        code, read = send(cell, 'query', {'consistency': 'at-least'}, {'min_version': first['version_token']},
                          member=voter - 1)
        ledger.append(dict(event='follower', status=code, response=read, minimum=first['version_token']))
    finally:
        ledger.close()
    return verify_attempts(read_events(path), original, report)


def audit_seeds(root, report, events):
    declared = report.get('recovered_seeds', [])
    require(set(p.name for p in root.glob('seed-recovery-*.jsonl')) ==
            {f'seed-recovery-{cell}.jsonl' for cell in declared}, 'undeclared or missing seed recovery')
    observed = []
    original = None
    for row in events:
        if row['event'] == 'seed_invoke':
            original = {k: v for k, v in row.items() if k != 'order'}
        elif row['event'] == 'seed_complete' and row.get('recovered'):
            cell = row['cell']
            require(cell in declared and original and original['cell'] == cell, 'undeclared seed resolution')
            receipt = verify_attempts(read_events(root / f'seed-recovery-{cell}.jsonl'), original, report)
            require(receipt == row['response'] and row['status'] == 200, 'seed ledger differs from recovery')
            observed.append(cell)
        elif row['event'] not in ('seed_invoke', 'seed_complete'):
            break
    require(observed == declared, 'seed recovery count differs')
