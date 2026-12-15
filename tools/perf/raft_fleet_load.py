#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Measure scheduled RF3 traffic before, during and after a managed 5-to-6 join."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import hashlib
from pathlib import Path
import threading
import time

from raft_fleet import save_new
from raft_fleet_operations import Run, node_id, scale_in_keep
from raft_metrics import node_samples, window_delta
from raft_run import reference_read_headers, request, require, summarize_ledger, validate_profile
from raft_workload import BatchedLedger, Ledger, WorkloadViolation, input_digest, model, reconcile, run_load


@dataclass(frozen=True)
class RouteHint:
    ordinal: int
    cohort: tuple
    node: int
    expires_at: float


class LiveRoutes:
    HINT_SECONDS = 5

    def __init__(self, run):
        self.run = run
        self.layout = run.report['layout']
        self.leaders = {}
        self.lock = threading.Lock()

    def invalidate(self, hint):
        with self.lock:
            if self.leaders.get(hint.ordinal) is hint:
                del self.leaders[hint.ordinal]

    def validate_reply(self, cell, reply):
        expected = self.layout['groups'][self.layout['cell_groups'][cell]]
        if (not isinstance(reply, dict) or reply.get('cell') != f'Workload:{cell}'
                or reply.get('group') != expected['group']
                or reply.get('group_incarnation') != expected['incarnation']):
            raise WorkloadViolation('response differs from the frozen cell and group history')

    def leader(self, cell, nodes, deadline):
        ordinal = self.layout['cell_groups'][cell]
        expected = self.layout['groups'][ordinal]
        cohort = tuple(nodes)
        with self.lock:
            previous = self.leaders.get(ordinal)
            if (previous is not None and previous.cohort == cohort
                    and time.monotonic() < min(previous.expires_at, deadline)):
                return previous
        preferred = previous.node if previous is not None else None
        candidates = [preferred, *[node for node in nodes if node != preferred]] if preferred in nodes else nodes
        while time.monotonic() < deadline:
            for node in candidates:
                remaining = deadline - time.monotonic()
                if remaining < .001:
                    return None
                try:
                    code, view = request(self.run.base(node), f'/admin/{cell}', self.run.token,
                                         timeout=min(1, remaining))
                except (OSError, ValueError):
                    continue
                if code == 200 and view.get('ready') and view.get('role') == 'Leader':
                    if view.get('group') != expected['group'] or view.get('group_incarnation') != expected['incarnation']:
                        raise WorkloadViolation('serving leader differs from the frozen group history')
                    hint = RouteHint(ordinal, cohort, node, time.monotonic() + self.HINT_SECONDS)
                    with self.lock:
                        # An observation already in flight can use its result,
                        # but cannot replace a newer hint or undo eviction.
                        if self.leaders.get(ordinal) is previous:
                            self.leaders[ordinal] = hint
                    return hint
            time.sleep(min(.05, max(0, deadline - time.monotonic())))
        return None


def send_reference(run, profile, nodes, cell, operation, body, headers, *, routes=None):
    timeout = 8 if headers.get('seed_setup') else profile['timing']['request_timeout_ms'] / 1000
    now = time.monotonic()
    deadline = min(now + timeout, headers.get('deadline_monotonic_seconds', now + timeout))
    timing = headers.get('dispatch_timing_ms')
    hint = None
    if routes is not None:
        try:
            hint = routes.leader(cell, nodes, deadline)
        finally:
            if timing is not None:
                timing['route'] = (time.monotonic() - now) * 1000
        if hint is None:
            return 503, {'error': 'no verified group leader before dispatch'}
    node = hint.node if hint is not None else nodes[cell % len(nodes)]
    if routes is not None or 'deadline_monotonic_seconds' in headers:
        timeout = deadline - time.monotonic()
    if timeout < .001:
        return 408, {'error': 'scheduled deadline elapsed before dispatch'}
    base = run.base(node)
    path = f'/cells/{cell}'
    if operation == 'command':
        wire_headers = {'x-command-id': headers['command_id'], 'x-retry-until-ms': str(headers['retry_until_ms'])}
        if 'deadline_monotonic_seconds' in headers:
            wire_headers['x-command-timeout-ms'] = str(int(timeout * 1000))
        args = {'method': 'POST', 'body': body, 'headers': wire_headers}
    else:
        query = reference_read_headers(body['consistency'], headers.get('min_version'))
        query['x-query-timeout-ms'] = str(int(timeout * 1000))
        args = {'headers': query}
    started = time.monotonic()
    try:
        code, reply = request(base, path, run.token, timeout=timeout, **args)
        if hint is not None:
            if code == 200:
                routes.validate_reply(cell, reply)
            else:
                routes.invalidate(hint)
        return code, reply
    except Exception:
        if hint is not None:
            routes.invalidate(hint)
        raise
    finally:
        if timing is not None:
            timing['http'] = (time.monotonic() - started) * 1000


def initialize(profile, ledger, send, run_id, seed_replay, seed_receipts, seed_attempts):
    state = {}
    for cell in range(profile['cells']['total']):
        command = {'kind': 'initialize',
                   'database_bytes': profile['database_bytes'][cell % len(profile['database_bytes'])]}
        client = hashlib.sha256(f'{run_id}:{cell}'.encode()).hexdigest()[:32]
        headers = {'command_id': f'{client}:1',
                   'retry_until_ms': int(time.time() * 1000) + profile['timing']['retry_window_ms']}
        prior = seed_replay.get(cell)
        if prior is not None:
            require(prior['event'] == 'seed_invoke' and prior['cell'] == cell
                    and prior['command_id'] == headers['command_id']
                    and prior['input_sha256'] == input_digest(command) and prior['input'] == command,
                    'retained seed invocation differs from the original cell command')
            headers['retry_until_ms'] = prior['retry_until_ms']
        ledger.append({'event': 'seed_invoke', 'cell': cell, 'input': command,
                       'input_sha256': input_digest(command), **headers})
        if cell in seed_receipts:
            code, reply = 200, seed_receipts[cell]
        else:
            deadline = time.monotonic() + 60
            seed_headers = {**headers, 'seed_setup': True}
            while True:
                remaining = headers['retry_until_ms'] - int(time.time() * 1000)
                require(0 < remaining <= 600000, 'retained seed command is outside its admissible deadline')
                try:
                    code, reply = send(cell, 'command', command, seed_headers)
                except OSError as error:
                    code, reply = None, {'transport_error': type(error).__name__}
                seed_attempts.append({'event': 'seed_attempt', 'cell': cell, 'status': code,
                                      'response': reply, **headers})
                if code == 200 or time.monotonic() >= deadline or code not in (None, 408, 503):
                    break
                if 'Invalid(' in reply.get('error', ''):
                    break
                time.sleep(.25)
        ledger.append({'event': 'seed_complete', 'cell': cell, 'status': code, 'response': reply})
        expected, changed = model(None, command)
        require(code == 200 and reply['state'] == expected and reply['changed'] == changed
                and reply['durability'] == profile['durability'], 'reference initialization failed')
        state[cell] = {'state': expected, 'next_sequence': 2, 'index': reply['index'],
                       'version_token': reply['version_token']}
    return state


def verify_replicas(run, placement, final, keep, required_boots):
    deadline = time.monotonic() + 600
    windows = run.verify_placement(placement['operation'], keep, deadline,
                                   required_boots=required_boots)
    inventory = windows[-1]
    nodes = {node_id(node): node for node in keep}
    count = 0
    for cell, expected in final.items():
        ordinal = run.report['layout']['cell_groups'][cell]
        for voter, member in inventory['memberships'][ordinal].items():
            remaining = deadline - time.monotonic()
            require(remaining > 0, 'replica verification deadline')
            code, reply = request(run.base(nodes[voter]), f'/cells/{cell}', run.token,
                                  timeout=min(5, remaining), headers={'x-read-consistency': 'linearizable',
                                      'x-query-members': str(member), 'x-query-attempt-ms': '5000'})
            require(code == 200 and reply['served_by'] == member and reply['served_by_node'] == voter
                    and all(reply[field] == expected[field] for field in (
                        'state', 'cell', 'incarnation', 'group', 'group_incarnation', 'sequence'))
                    and reply['index'] >= expected['index'], 'replica differs from the acknowledged history')
            count += 1
    require(run.status(1, deadline)['revision'] == inventory['revision'],
            'topology changed during replica verification')
    return {'revision': inventory['revision'], 'verified_cell_copies': count}


def performance_boundary(run, nodes, phase, edge):
    def sample(node):
        started = time.monotonic_ns()
        code, value = request(run.base(node), '/metrics', run.token)
        finished = time.monotonic_ns()
        require(code == 200, f'node {node} metrics returned HTTP {code}')
        return {'node': node, 'started_ns': started, 'finished_ns': finished, 'sample': value}

    with ThreadPoolExecutor(max_workers=len(nodes)) as executor:
        rows = list(executor.map(sample, nodes))
    save_new(run.root / f'{phase}-performance-{edge}.json', rows)
    return node_samples(rows, nodes)


def measure(run, transition_seconds, interrupt_controller, keep=None, *, seed_replay=None, seed_receipts=None,
            stage_metrics=False):
    if keep is not None:
        keep = scale_in_keep(keep)
    profile = run.report.get('workload_profile')
    require(profile is not None, 'provision with --workload-profile before running measured scale-out')
    validate_profile(profile)
    require(profile['timing']['warmup_seconds'] >= 30 and profile['timing']['measurement_seconds'] >= 120
            and profile['arrival']['rate_per_second'] > 0 and 0 < profile['read_fraction'] < 1
            and profile['read_consistency'] == 'linearizable' and transition_seconds >= 120
            and profile['timing']['retry_window_ms'] <= 600000,
            'profile must schedule linearizable reads and writes with full measurement windows')
    require(run.policy['nodes'] == 6 and not (run.root / 'scale-out.json').exists(),
            'measured scale-out requires a fresh staged sixth node')
    require(run.status(6)['state'] == 'Registered', 'sixth node is already eligible for admission')
    deployed = run.report['build']['binary_sha256']
    for container in run.report['containers']:
        require(run.docker('exec', container, 'sha256sum', '/proc/1/exe').split()[0] == deployed,
                'deployed executable differs from the verified image')
    before_nodes = list(range(1, 6))
    run.command(1, 'scale-out-start', lambda: {'action': 'StartTopology'})
    before = run.placement(time.monotonic() + 600, keep=before_nodes)
    path = run.root / 'scale-out-operations.jsonl'
    ledger = BatchedLedger(path)
    seed_attempts = Ledger(run.root / 'scale-out-seed-attempts.jsonl')
    run_id = run.report['run_id']
    report = {'profile_sha256': input_digest(profile), 'binary_sha256': deployed,
              'durability': profile['durability'],
              'baseline_operation': before['operation_id'], 'phases': {},
              'correctness': None, 'completed': False, 'routing': 'bounded-group-leader-hints',
              'route_hint_seconds': LiveRoutes.HINT_SECONDS,
              'ledger_sync': {'max_records': BatchedLedger.MAX_BATCH}}
    routes = LiveRoutes(run)

    def send(cell, operation, body, headers):
        return send_reference(run, profile, ingress, cell, operation, body, headers, routes=routes)

    def load(phase, seconds, on_start=None):
        print(f'{phase} at {profile["arrival"]["rate_per_second"]} offered operations/s for {seconds}s', flush=True)
        observe = stage_metrics and phase.startswith('steady-')
        stages = {}

        def capture(edge):
            try:
                return performance_boundary(run, ingress, phase, edge)
            except (OSError, ValueError) as error:
                stages[edge + '_error'] = str(error)
                return None

        before = capture('before') if observe else None
        result = run_load(profile, phase, seconds, state, ledger, send, run_id,
                          on_start=on_start, enforce_scheduled_deadline=True)
        if observe:
            after = capture('after')
            if before is not None and after is not None:
                try:
                    stages['nodes'] = window_delta(before, after)
                except ValueError as error:
                    stages['delta_error'] = str(error)
        report['phases'][phase] = {
            **result, 'ingress': ingress, 'attempt_timeout_ms': profile['timing']['request_timeout_ms'],
            'summary': summarize_ledger(path, phase, seconds, deadline_ms=profile['timing']['request_timeout_ms']),
        }
        if observe:
            report['phases'][phase]['performance'] = stages
        require(not result['ambiguous'] and not result['blocked_cells'],
                'reference history requires reconciliation before continuing')
        return result

    def move(phase, action):
        with ThreadPoolExecutor(max_workers=1) as controller:
            def apply():
                began = time.monotonic()
                placement = action()
                return placement, {'began': began, 'finished': time.monotonic()}

            def start_transition(_):
                nonlocal operation
                operation = controller.submit(apply)

            operation = None
            transition = load(phase, transition_seconds, start_transition)
            placement, timing = operation.result()
        began = transition['started_monotonic_seconds']
        interval = tuple(timing[field] - began for field in ('began', 'finished'))
        require(0 <= interval[0] < interval[1] <= transition_seconds,
                'scheduled traffic did not cover the full topology operation')
        timing['operation_id'] = placement['operation']['operation_id']
        timing['traffic'] = summarize_ledger(
            path, phase, transition_seconds, deadline_ms=profile['timing']['request_timeout_ms'],
            scheduled_window=interval,
        )
        report[phase] = timing
        return placement

    def verify(phase, placement, nodes, boots):
        verified = reconcile(path)
        report['correctness'][phase] = {key: value for key, value in verified.items() if key != 'final'}
        report['correctness'][phase]['replicas'] = verify_replicas(run, placement, verified['final'], nodes, boots)

    try:
        ingress = before_nodes
        state = initialize(profile, ledger, send, run_id, seed_replay or {}, seed_receipts or {}, seed_attempts)
        load('warmup-five', profile['timing']['warmup_seconds'])
        load('steady-five', profile['timing']['measurement_seconds'])
        ingress = list(range(1, 7))
        placement = move('scale-out', lambda: run.scale_out(interrupt_controller))
        load('warmup-six', profile['timing']['warmup_seconds'])
        load('steady-six', profile['timing']['measurement_seconds'])
        report['correctness'] = {}
        boots = {placement['staged_node']: placement['staged_boot']}
        verify('scale-out', placement, ingress, boots)
        steady = ['steady-five', 'steady-six']
        if keep is not None:
            placement = move('scale-in', lambda: run.scale_in(keep))
            ingress = keep
            load('warmup-scale-in', profile['timing']['warmup_seconds'])
            load('steady-scale-in', profile['timing']['measurement_seconds'])
            verify('scale-in', placement, ingress, {node: boot for node, boot in boots.items() if node in keep})
            steady.append('steady-scale-in')
        require(all(report['phases'][phase]['summary']['by_operation'][operation]['successful_samples'] >= 1000
                    for phase in steady for operation in ('command', 'query')),
                'fewer than 1000 successful samples for a steady read or write p99')
        slo = profile['slo']
        for phase in steady:
            summary = report['phases'][phase]['summary']
            report['phases'][phase]['meets_slo'] = (
                all(p['p99'] < slo['p99_ms'] for p in summary['latency_by_operation_ms'].values())
                and all(o['deadline_miss_fraction'] <= slo['max_error_fraction']
                        for o in summary['by_operation'].values())
                and sum(o['goodput_per_second'] for o in summary['by_operation'].values())
                >= slo['min_completed_per_second'])
        report['completed'] = True
    finally:
        ledger.close()
        seed_attempts.close()
        with path.open('rb') as stream:
            report['ledger_sha256'] = hashlib.file_digest(stream, 'sha256').hexdigest()
        save_new(run.root / 'scale-out-load.json', report)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run', type=Path, required=True)
    parser.add_argument('--transition-seconds', type=int, default=600)
    parser.add_argument('--interrupt-controller', action='store_true')
    parser.add_argument('--scale-in-keep', type=int, nargs='+')
    parser.add_argument('--stage-metrics', action='store_true',
                        help='capture native stage histograms around steady workload windows')
    args = parser.parse_args()
    measure(Run(args.run), args.transition_seconds, args.interrupt_controller, args.scale_in_keep,
            stage_metrics=args.stage_metrics)


if __name__ == '__main__':
    main()
