#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Admit measured Colima capacity and initialize managed RF3 histories.

Every mutation uses the deployment runner's persisted exact-request protocol.
An unknown result stops this invocation; rerun the same mode to reconcile it.
Admission and birth alone do not qualify failure recovery or performance.
"""
import argparse
import hashlib
import json
from pathlib import Path
import time

from raft_fleet import apply, engine, initial_nodes, save_new, staged_node, sync_existing
from raft_fleet_storage import GIB, MOUNTS, Storage, loop_binding, validate_storage
from raft_run import read_json, request, require
from raft_groups import Layout, group_members


def node_id(node):
    return bytes([node] * 16).hex()


def scale_in_keep(keep, nodes=6):
    keep = sorted(keep)
    require(4 <= len(keep) <= 5 and keep[0] == 1 and keep[-1] <= nodes and len(set(keep)) == len(keep),
            'keep must contain four or five distinct lab nodes including node one')
    return keep


def kernel_limits(lines):
    require(len(lines) == 4, 'incomplete kernel capacity measurement')
    quota, period = [int(value) for value in lines[0].split()]
    memory, swap, used = [int(value) for value in lines[1:]]
    require(quota == period and period > 0 and memory == 3 * GIB and swap == 0
            and 0 < used <= memory, 'kernel capacity differs from the node profile')
    return {'cpu_millis': quota * 1000 // period, 'memory_bytes': memory,
            'memory_swap_disabled': True, 'used_memory_bytes': used}


def mount_bindings(mounts):
    # Engine inspection enumerates mounts from a map; list order is not an
    # identity. Keep every field and reject duplicate destinations before
    # comparing the two observations.
    bindings = {}
    for mount in mounts:
        destination = mount['Destination']
        require(destination not in bindings, 'duplicate mount destination')
        bindings[destination] = mount
    return bindings


class PlacementRevisionChanged(Exception):
    """A placement observation crossed a rooted catalog revision."""


class Run:
    def __init__(self, root):
        self.root = root.resolve()
        self.report = read_json(self.root / 'report.json')
        require(self.report['registered'] and self.report.get('bounded_storage'),
                'a completed bounded-storage deployment is required')
        self.policy = self.report['policy']
        validate_storage(self.policy)
        self.token = (self.root / 'config/token').read_text().strip()
        self.docker = engine(self.report['context'], self.root)

    def base(self, node):
        require(type(node) is int and 1 <= node <= self.policy['nodes'], 'invalid node')
        return f"http://127.0.0.1:{self.report['port_base'] + node}"

    def status(self, node, deadline=None):
        cutoff = time.monotonic() + 15
        deadline = cutoff if deadline is None else min(deadline, cutoff)
        while time.monotonic() < deadline:
            try:
                remaining = deadline - time.monotonic()
                require(remaining > 0, 'fresh rooted status deadline')
                code, value = request(self.base(node), '/fleet', self.token, timeout=min(2, remaining))
                if code == 200 and value.get('trust_revision') == value['revision']:
                    require(value['boot'] is not None, 'missing admitted boot')
                    return value
            except (OSError, ValueError):
                pass
            time.sleep(min(.2, max(0, deadline - time.monotonic())))
        raise ValueError('fresh rooted status unavailable')

    def identity(self, key, revision):
        digest = hashlib.sha256((self.report['run_id'] + ':' + key).encode()).digest()
        return {'id': list(digest[:16]), 'operation': self.policy['incarnation'],
                'principal': self.policy['owner'], 'expected_revision': revision}

    def command(self, node, key, make):
        # The factory (including fresh revision/evidence capture) is never run
        # for an existing intent. Retrying cannot silently change its payload.
        digest = hashlib.sha256(key.encode()).hexdigest()
        path = self.root / f'scenario-{digest}.json'
        if not path.exists():
            body = make()
            save_new(path, {'node': node, 'key': key, 'command': body})
        intent = read_json(path)
        require(intent['node'] == node and intent['key'] == key, 'scenario intent conflict')
        command = self.root / f'scenario-{digest}-command.json'
        if command.exists():
            require(read_json(command) == intent['command'], 'scenario payload changed')
        else:
            save_new(command, intent['command'])
        return apply(argparse.Namespace(run=self.root, node=node, command=command))

    def measure(self, node):
        before = self.status(node)
        require(before['state'] == 'Registered' and before['registered_histories'] == 0
                and before['groups'] == 0, 'initial qualification requires an empty Registered node')
        cid = self.report['containers'][node - 1]
        inspected = json.loads(self.docker('inspect', cid))[0]
        config = inspected['HostConfig']
        labels = inspected['Config']['Labels']
        require(inspected['Id'] == cid and inspected['State']['Running']
                and inspected['RestartCount'] == 0
                and labels.get('io.cellar.fleet.lab') == self.report['run_id']
                and labels.get('io.cellar.fleet.node') == bytes([node] * 16).hex()
                and config['NanoCpus'] == 10**9 and config['Memory'] == 3 * GIB
                and config['MemorySwap'] == 3 * GIB and config['ReadonlyRootfs']
                and config['RestartPolicy']['Name'] == 'no'
                and config['Tmpfs'] == {'/tmp': 'rw,nosuid,nodev,size=134217728'}
                and config['LogConfig'] == {'Type': 'local', 'Config': {'max-size': '8m', 'max-file': '2'}},
                'container identity or enforced resource policy changed')
        kernel = kernel_limits(self.docker('exec', cid, 'cat',
            '/sys/fs/cgroup/cpu.max', '/sys/fs/cgroup/memory.max',
            '/sys/fs/cgroup/memory.swap.max', '/sys/fs/cgroup/memory.current').splitlines())
        storage = read_json(self.root / 'storage-verification.json')['volumes']
        mounted = mount_bindings(inspected['Mounts'])
        measured = {}
        for role, destination in MOUNTS.items():
            record = storage[f'node{node}-{role}']
            require(record['bytes'] == self.policy['storage'][role + '_bytes']
                    and record['volume'] == f"{self.report['prefix']}-node{node}-{role}",
                    'retained storage record differs from deployment policy')
            mount = mounted.get(destination, {})
            require(mount.get('Name') == record['volume'] and mount.get('RW') is True,
                    'native storage mount differs from its retained filesystem')
            volume = json.loads(self.docker('volume', 'inspect', record['volume']))[0]
            require(volume['Labels'].get('io.cellar.fleet.lab') == self.report['run_id']
                    and volume['Options'] == {'type': 'ext4', 'device': record['device'], 'o': 'rw,nodiscard'},
                    'storage volume binding changed')
            binding = json.loads(Storage.guest(None, 'sudo', 'losetup', '--list', '--json',
                                 '--output', 'NAME,BACK-FILE', record['device'], context=self.report['context']))
            loop_binding(binding, record['device'], record['backing'])
            require(Storage.guest(None, 'sudo', 'blkid', '-s', 'UUID', '-o', 'value', record['device'],
                                  context=self.report['context'])
                    == record['uuid'], 'storage filesystem identity changed')
            block, total, available = [int(n) for n in self.docker('exec', cid, 'stat', '-f',
                                        '-c', '%S %b %a', destination).split()]
            require(block > 0 and 0 < available <= total and total * block <= record['bytes'],
                    'invalid filesystem capacity measurement')
            measured[role] = {'binding': record, 'usable_bytes': total * block,
                              'available_bytes': available * block}
        require(sum(item['usable_bytes'] for item in measured.values()) >= self.policy['durable_bytes'],
                'mounted filesystems cannot cover declared capacity')
        after = self.status(node)
        final = json.loads(self.docker('inspect', cid))[0]
        require(before == after and final['State']['Running']
                and final['State']['StartedAt'] == inspected['State']['StartedAt']
                and final['HostConfig'] == config and mount_bindings(final['Mounts']) == mounted,
                'node changed during capacity measurement')
        record = {'node': node, 'container': cid, 'started_at': final['State']['StartedAt'],
                  'native': after, 'kernel': kernel, 'storage': measured, 'policy': self.policy}
        used_memory = max(kernel['used_memory_bytes'], after['bounded_buffer_bytes'])
        require(used_memory < kernel['memory_bytes'], 'native buffers exceed capacity')
        path = self.root / f'capacity-node{node}-evidence-{time.time_ns()}.json'
        save_new(path, record)
        digest = hashlib.sha256(path.read_bytes()).digest()
        return {'boot': after['boot'], 'profile_revision': 1, 'profile_digest': after['profile_digest'],
                **kernel, 'used_memory_bytes': used_memory,
                'durable_bytes': self.policy['durable_bytes'], 'engine_slots': self.policy['group_capacity'],
                'used_durable_bytes': self.policy['resources']['durable_overhead_bytes'],
                'evidence_digest': list(digest), 'evidence_reference': 'colima-capacity-1:' + digest.hex()}

    def admit(self, nodes=None):
        if nodes is None:
            nodes = range(1, initial_nodes(self.policy) + 1)
        for node in nodes:
            path = self.root / f'capacity-node{node}-attestation.json'
            if not path.exists():
                save_new(path, self.measure(node))
            attestation = read_json(path)
            for action in ('Qualify', 'Activate'):
                key = f'capacity-{node}-{action}'
                self.command(node, key, lambda: {'action': 'Capacity', 'request': {
                    'identity': self.identity(key, self.status(node)['revision']),
                    'attestation': attestation, 'action': action}})
                state = self.status(node)['state']
                require(state in ('Ready', 'Active') if action == 'Qualify' else state == 'Active',
                        'capacity transition did not settle')
            print(f'Node {node}: measured capacity Active', flush=True)

    def seed(self, *, initial=None):
        if initial is None:
            initial = initial_nodes(self.policy)
        require(all(self.status(n)['state'] == 'Active' for n in range(1, initial + 1)),
                'all intended initial voters must have Active capacity')
        staged = staged_node(self.policy)
        if staged is not None:
            require(self.status(staged)['state'] in ('Registered', 'Ready'),
                    'the staged node must remain ineligible during the initial seed')
            self.install_origins(list(range(1, initial + 1)))
        layout = Layout(self.policy['cells'], self.policy['cells_per_group'],
                        'Workload' if self.report.get('workload_profile') else 'Counter')
        require(self.report['layout'] == layout.json(initial), 'frozen population changed')
        histories = [{'ordinal': g['ordinal'], 'group': list(bytes.fromhex(g['group'])),
                      'incarnation': list(bytes.fromhex(g['incarnation']))} for g in layout.groups]
        # The first complete range map requires every physical birth. Never
        # publish a per-cell or partial topology while other births are pending.
        for history in histories:
            ordinal = history['ordinal']
            voters = group_members(ordinal, initial)
            key = f'birth-{ordinal}-Reserve'
            self.command(1, key, lambda: {'action': 'Reserve', 'history': history,
                'request': self.identity(key, self.status(1)['revision']), 'voters': voters})
        for history in histories:
            ordinal = history['ordinal']
            key = f'birth-{ordinal}-Confirm'
            self.command(1, key, lambda: {'action': 'Confirm', 'history': history,
                'request': self.identity(key, self.status(1)['revision'])})
            self.command(1, f'archive-{ordinal}', lambda: {'action': 'InitializeArchive', 'history': history})
        for history in histories:
            ordinal = history['ordinal']
            for node in group_members(ordinal, initial):
                self.command(node, f'birth-{ordinal}-activate-{node}',
                             lambda: {'action': 'ActivateInitial', 'history': history})
            print(f'Group {ordinal}: initial RF3 members attached', flush=True)
        self.enroll_cells(layout, initial)
        print(f'Enrolled {layout.total} logical cells in {len(layout.groups)} physical groups', flush=True)

    def enroll_cells(self, layout, initial):
        for cell in range(layout.total):
            node = self.enrollment_leader(cell, layout.members(cell, initial), layout.group(cell))
            # A newly elected leader sees the same deterministic cell creation
            # identity, even though its HTTP dispatch has a different receiver.
            self.command(node, f'enroll-{cell}-{node}', lambda: {'action': 'Enroll', 'cell': cell})

    def enrollment_leader(self, cell, voters, group):
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            for node in voters:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                try:
                    code, view = request(self.base(node), f'/admin/{cell}', self.token,
                                         timeout=min(2, remaining))
                except (OSError, ValueError):
                    continue
                if code == 200 and view.get('ready') and view.get('role') == 'Leader' and view.get('leader') == node:
                    require(view['group'] == group['group'] and view['group_incarnation'] == group['incarnation'],
                            'initial voter serves a different group history')
                    return node
            time.sleep(min(.25, max(0, deadline - time.monotonic())))
        raise ValueError(f'no elected initial leader for cell {cell}')

    def install_origins(self, nodes):
        revision = self.status(nodes[0])['revision']
        for node in nodes:
            status = self.status(node)
            require(status['state'] == 'Active' and status['revision'] == revision,
                    'ingress policy requires one fresh Active fleet revision')
        for node in nodes:
            reply = self.command(node, f'origins-{len(nodes)}-{node}', lambda: {'action': 'InstallOrigins'})
            require(reply['revision'] == revision and reply['origins'] == [peer for peer in nodes if peer != node],
                    'authenticated ingress cohort differs from the intended Active nodes')

    def observe(self, node, body, deadline):
        remaining = deadline - time.monotonic()
        require(remaining > 0, 'fleet observation deadline')
        code, reply = request(self.base(node), '/fleet', self.token, method='POST',
                              body=body, timeout=min(remaining, 6))
        return reply if code == 200 else None

    def placement(self, deadline, keep=None, operation=None, previous=None, moving=False,
                  *, poll_interval=.25):
        expected = None if keep is None else [node_id(n) for n in keep]
        snapshot = None
        while time.monotonic() < deadline:
            snapshot = self.status(1, deadline)['topology']
            current = snapshot['active' if moving else 'placement']
            if (current and current['operation_id'] != previous
                    and (operation is None or current['operation_id'] == operation)
                    and (expected is None or current['keep'] == expected)):
                if moving and current['phase'] == 'running' and current['admitted_movements'] > 0:
                    return current
                if not moving and snapshot['active'] is None and current['converged']:
                    return current
            if moving and snapshot['active'] is None and current is None:
                completed = snapshot['placement']
                require(not completed or completed['operation_id'] == previous
                        or completed['keep'] != expected or not completed['converged'],
                        'placement completed before the controller interruption')
            time.sleep(min(poll_interval, max(0, deadline - time.monotonic())))
        evidence = self.root / f'placement-timeout-{time.time_ns()}.json'
        save_new(evidence, {'expected_keep': expected, 'operation': operation, 'previous': previous,
                            'awaiting_movement': moving, 'last_rooted_status': snapshot})
        raise ValueError(f'fleet placement did not reach the requested proof; see {evidence}')

    def verify_placement(self, operation, keep, deadline, *, required_boots=None):
        expected = {node_id(n): n for n in keep}
        required_boots = required_boots or {}
        layout = self.report['layout']
        groups = layout['groups']
        representatives = {}
        for cell, ordinal in enumerate(layout['cell_groups']):
            representatives.setdefault(ordinal, cell)
        windows = []
        while len(windows) < 3:
            require(time.monotonic() < deadline, 'convergence verification deadline')
            try:
                sample = self.observe_placement(operation, keep, expected, groups, representatives,
                                                required_boots, deadline)
            except PlacementRevisionChanged:
                # Cleanup settles through its own catalog CAS. Discard the
                # interrupted sample and start a fresh coherent inventory walk.
                windows.clear()
                time.sleep(min(.25, max(0, deadline - time.monotonic())))
                continue
            if windows and sample['revision'] != windows[-1]['revision']:
                windows.clear()
            windows.append(sample)
            if len(windows) < 3:
                require(deadline - time.monotonic() >= 10, 'insufficient convergence observation time')
                time.sleep(10)
        require(time.monotonic() < deadline, 'convergence verification deadline')
        return windows

    def observe_placement(self, operation, keep, expected, groups, representatives, required_boots, deadline):
        start = self.status(1, deadline)
        topology = start['topology']
        require(topology['active'] is None and topology['placement']['converged']
                and topology['placement']['operation_id'] == operation['operation_id'],
                'governing topology changed during verification')

        def same_revision(status):
            if status['revision'] != start['revision']:
                raise PlacementRevisionChanged

        counts = dict.fromkeys(expected, 0)
        readers = {}
        memberships = []
        for ordinal in range(len(groups)):
            proof = None
            for node in keep:
                try:
                    proof = self.observe(node, {'action': 'ObserveVoters', 'ordinal': ordinal}, deadline)
                except (OSError, TimeoutError):
                    continue
                if proof is not None:
                    break
            if proof is None or proof['revision'] != start['revision']:
                same_revision(self.status(1, deadline))
            require(proof is not None and proof['ordinal'] == ordinal
                    and proof['revision'] == start['revision'], 'missing fresh group quorum proof')
            members = proof['members']
            require(len(members) == len(set(members.values())) == 3
                    and members.keys() <= expected.keys()
                    and all(type(member) is int and member > 0 for member in members.values()),
                    'group quorum is outside the stable RF3 keep set')
            for voter, member in members.items():
                counts[voter] += 1
                readers.setdefault(voter, (ordinal, member))
            memberships.append(members)
        same_revision(self.status(1, deadline))
        require(max(counts.values()) - min(counts.values()) <= 1 and min(counts.values()) > 0,
                'live serving copies have not spread across the keep set')
        reads = {}
        for voter, (ordinal, member) in sorted(readers.items()):
            node = expected[voter]
            before = self.status(node, deadline)
            same_revision(before)
            require(before['state'] == 'Active'
                    and before['boot'] == required_boots.get(node, before['boot']),
                    'foreground proof requires the expected Active boot')
            remaining = deadline - time.monotonic()
            require(remaining > 0, 'foreground proof deadline')
            reference = self.report.get('workload_profile') is not None
            endpoint = 'cells' if reference else 'counters'
            code, reply = request(self.base(node), f'/{endpoint}/{representatives[ordinal]}', self.token,
                                  timeout=min(6, remaining), headers={'x-read-consistency': 'linearizable',
                                      'x-query-members': str(member), 'x-query-attempt-ms': '5000'})
            after = self.status(node, deadline)
            same_revision(after)
            require(code == 200 and reply['served_by'] == member
                    and (not reference or reply['served_by_node'] == voter)
                    and reply['group'] == groups[ordinal]['group']
                    and reply['group_incarnation'] == groups[ordinal]['incarnation'],
                    'foreground read failed to use the verified voter')
            require(after['boot'] == before['boot'],
                    'serving boot changed during foreground proof')
            reads[voter] = {'group': reply['group'], 'index': reply['index'], 'member': member,
                            'boot': before['boot']}
        same_revision(self.status(1, deadline))
        return {'revision': start['revision'], 'copies': dict(sorted(counts.items())),
                'memberships': memberships, 'foreground_reads': reads}

    def scale_out(self, interrupt_controller=False):
        staged = staged_node(self.policy)
        require(staged is not None, 'scale-out requires a policy with a staged node')
        deadline = time.monotonic() + 600
        intent = self.root / 'scale-out.json'
        activation = self.root / 'scale-out-activation.json'
        if not intent.exists():
            self.command(1, 'scale-out-start', lambda: {'action': 'StartTopology'})
            initial = self.placement(deadline, keep=list(range(1, staged)))
            joining = self.status(staged)
            require(joining['state'] == 'Registered' and joining['groups'] == 0
                    and joining['registered_histories'] == 0, 'the staged node was not empty')
            require(len(self.report['layout']['groups']) * 3 >= staged,
                    'not enough groups to place a replica on every node')
            save_new(intent, {'previous': initial['operation_id'], 'boot': joining['boot'],
                              'interrupt_controller': interrupt_controller, 'observed_ns': time.time_ns()})
        scenario = read_json(intent)
        sync_existing(intent)
        require(scenario['interrupt_controller'] == interrupt_controller,
                'scale-out retry changed controller interruption policy')
        joining = self.status(staged, deadline)
        require(joining['boot'] == scenario['boot'], 'the staged node boot changed')
        if joining['state'] != 'Active':
            # Qualification changes the catalog. Hold the controller while
            # recording both capacity receipts before it chooses a new keep set.
            self.command(1, 'scale-out-qualify-pause', lambda: {'action': 'StopTopology'})
        self.admit([staged])
        active_boot = self.status(staged, deadline)
        require(active_boot['state'] == 'Active' and active_boot['boot'] == scenario['boot'],
                'staged node activation changed its boot')
        if not activation.exists():
            save_new(activation, {'boot': active_boot['boot'], 'revision': active_boot['revision'],
                                  'observed_ns': time.time_ns()})
        activation_record = read_json(activation)
        require(activation_record['boot'] == scenario['boot'], 'retained activation names another boot')
        keep = list(range(1, staged + 1))
        pause = self.root / 'scale-out-paused.json'
        if not (self.root / 'scale-out-origins-installed.json').exists():
            self.install_origins(keep)
            save_new(self.root / 'scale-out-origins-installed.json', {'boot': scenario['boot']})
        if not pause.exists():
            self.command(1, 'scale-out-reconcile', lambda: {'action': 'StartTopology'})
        original = None
        if interrupt_controller and not pause.exists():
            moving = self.placement(deadline, keep=keep, previous=scenario['previous'], moving=True)
            self.command(1, 'scale-out-pause', lambda: {'action': 'StopTopology'})
            observed = self.status(1)
            active = observed['topology']['active']
            require(not observed['topology_running'] and active is not None
                    and active['phase'] == 'running' and active['operation_id'] == moving['operation_id'],
                    'controller did not stop with the original operation still admitted')
            save_new(pause, {'operation': active['operation_id'], 'revision': observed['revision'],
                             'observed_ns': time.time_ns()})
        if interrupt_controller:
            original = read_json(pause)['operation']
            sync_existing(pause)
            self.command(1, 'scale-out-resume', lambda: {'action': 'StartTopology'})
        done = self.placement(deadline, keep=keep, operation=original, previous=scenario['previous'])
        completion_ns = time.time_ns()
        windows = self.verify_placement(done, keep, deadline, required_boots={staged: scenario['boot']})
        result = {'operation': done, 'staged_node': staged, 'staged_boot': scenario['boot'],
                  'activation': activation_record,
                  'placement_observed_ns': completion_ns, 'verified_ns': time.time_ns(), 'windows': windows}
        report = self.root / f'scale-out-placement-{time.time_ns()}.json'
        save_new(report, result)
        print(f'RF3 scale-out verified in {report}', flush=True)
        return result

    def scale_in(self, keep):
        require(staged_node(self.policy) is not None, 'scale-in requires a policy with a staged node')
        keep = scale_in_keep(keep, self.policy['nodes'])
        deadline = time.monotonic() + 600
        key = 'scale-in-' + '-'.join(map(str, keep))
        intent = self.root / f'{key}.json'
        target = [node_id(n) for n in keep]
        self.command(1, f'{key}-start', lambda: {'action': 'StartTopology'})
        if not intent.exists():
            before = self.placement(deadline)
            require(set(target) < set(before['keep']), 'scale-in must remove existing eligible nodes')
            require(len(self.report['layout']['groups']) * 3 >= len(keep), 'not enough groups for the keep set')
            snapshot = self.status(1)['topology']
            require(snapshot['active'] is None and snapshot['placement']['operation_id'] == before['operation_id'],
                    'fleet placement changed during scale-in preview')
            operation = hashlib.sha256(f"{self.report['run_id']}:{key}:{before['operation_id']}".encode()).hexdigest()[:32]
            save_new(intent, {'action': 'BeginTopology', 'request': {
                'catalog_id': snapshot['catalog_id'], 'operation_id': operation,
                'expected_revision': snapshot['observed_revision'], 'keep': target,
                'policy': self.policy['resources']['placement']}})
        body = read_json(intent)
        sync_existing(intent)
        require(body['request']['keep'] == target, 'retained scale-in target differs')
        accepted = self.command(1, key, lambda: body)
        operation = body['request']['operation_id']
        require(accepted['operation_id'] == operation and accepted['keep'] == target,
                'scale-in receipt differs from the retained request')
        done = self.placement(deadline, keep=keep, operation=operation)
        windows = self.verify_placement(done, keep, deadline)
        result = {'operation': done, 'windows': windows}
        report = self.root / f'{key}-placement-{time.time_ns()}.json'
        save_new(report, result)
        print(f'RF3 scale-in placement verified in {report}', flush=True)
        return result
def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('admit', 'seed', 'scale-out', 'scale-in', 'online-scale-in'))
    parser.add_argument('--run', type=Path, required=True)
    parser.add_argument('--keep', type=int, nargs='+')
    parser.add_argument('--interrupt-controller', action='store_true')
    parser.add_argument('--require-departing-leader', action='store_true',
                        help='require observed handoff under traffic in a fresh five-node run')
    args = parser.parse_args()
    if args.require_departing_leader and args.mode != 'online-scale-in':
        parser.error('--require-departing-leader applies only to online-scale-in')
    if (args.mode in ('scale-in', 'online-scale-in')) != (args.keep is not None):
        parser.error('--keep is required for scale-in only')
    if args.interrupt_controller and args.mode != 'scale-out':
        parser.error('--interrupt-controller applies only to scale-out')
    run = Run(args.run)
    if args.mode == 'online-scale-in':
        from raft_fleet_scale_in import execute
        execute(run, scale_in_keep(args.keep, run.policy['nodes']),
                require_leader=args.require_departing_leader)
    elif args.mode == 'scale-in':
        run.scale_in(args.keep)
    elif args.mode == 'scale-out':
        run.scale_out(args.interrupt_controller)
    else:
        getattr(run, args.mode.replace('-', '_'))()


if __name__ == '__main__':
    main()
