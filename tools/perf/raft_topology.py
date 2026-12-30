# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Bounded local placement and evidence checks for three-voter groups."""
import math

import raft_storage

from raft_groups import BalancedSchedule, cached_layout, profile_layout, group_members


def require(condition, message):
    if not condition:
        raise ValueError(message)


def members(cell, nodes, layout):
    return layout.members(cell, nodes)


def placement(total, nodes, occupancy, class_name='Workload'):
    return cached_layout(total, occupancy, class_name).placement(nodes)


def local_placement(profile):
    topology = profile['topology']
    require(type(topology['nodes']) is int and 3 <= topology['nodes'] <= 5,
            'local topology requires three to five nodes')
    require(topology['voters'] == 3 and topology['failure_domains'] == 1,
            'local topology requires three voters in one Colima VM; Q1 remains a separate gate')
    result = profile_layout(profile).placement(topology['nodes'])
    require(all(0 <= node['replica_groups'] <= 4096 for node in result),
            'placement requires over-capacity local hosts')
    return result


def node_cpuset(index, width):
    return ','.join(str(cpu) for cpu in range(index * width, (index + 1) * width))


def node_flags(index, resources):
    width = resources['node_cpus']
    memory = str(resources['node_memory_bytes'])
    return ['--cpus', str(width), '--cpuset-cpus', node_cpuset(index, width),
            '--memory', memory, '--memory-swap', memory]


def cgroup_matches(row, resources):
    return (row['cpu_max'] == f"{resources['node_cpus'] * 100000} 100000"
            and row['memory_max'] == resources['node_memory_bytes'] and row['swap_max'] == 0)


def vm_requirements(nodes, resources=None):
    require(type(nodes) is int and 3 <= nodes <= 5, 'local topology requires three to five nodes')
    # Distinct CPU sets for every node and RustFS, plus one spare CPU and
    # one GiB beyond the sum of all container memory limits.
    if resources is None:
        resources = dict(node_cpus=1, node_memory_bytes=3 * 1024**3)
    return {'cpus': nodes * resources['node_cpus'] + 3,
            'memory_bytes': nodes * resources['node_memory_bytes'] + 5 * 1024**3}


def verify_topology(rows, total, nodes, occupancy):
    layout = cached_layout(total, occupancy)
    require(isinstance(rows, list) and len(rows) == total * nodes, 'incomplete topology scan')
    seen, physical = set(), set()
    observed = [{'node': n, 'leader_groups': 0, 'replica_groups': 0, 'leader_cells': 0, 'replica_cells': 0}
                for n in range(1, nodes+1)]
    for row in rows:
        cell, node = row['cell'], row['node']
        require(type(cell) is int and 0 <= cell < total and type(node) is int and 1 <= node <= nodes,
                'invalid topology identity')
        require((cell, node) not in seen and row['status'] == 200, 'duplicate or unavailable topology observation')
        seen.add((cell, node))
        view, group = row['response'], layout.group(cell)
        require(type(view['cell']) is int and type(view['node']) is int and view['cell'] == cell and view['node'] == node,
                'topology response identity mismatch')
        require(view['group_ordinal'] == group['ordinal'] and view['group'] == group['group']
                and view['group_incarnation'] == group['incarnation'] and view['group_cells'] == group['cells'],
                'physical history/range population differs from layout')
        assigned = layout.members(cell, nodes)
        require(view['registered'] is (node in assigned), 'actual registration differs from planned voters')
        if node not in assigned:
            continue
        require(view['observed_cells'] == group['cells'], 'applied physical group occupancy differs')
        observed[node-1]['replica_cells'] += 1
        leader = assigned[0]
        require(view['leader'] == leader and view['role'] == ('Leader' if node == leader else 'Voter'),
                'actual role or leader differs from placement')
        fresh = (group['ordinal'], node) not in physical
        physical.add((group['ordinal'], node))
        observed[node-1]['replica_groups'] += int(fresh)
        if node == leader:
            observed[node-1]['leader_cells'] += 1
            observed[node-1]['leader_groups'] += int(fresh)
            require(isinstance(view['voters'], list) and all(type(voter) is int for voter in view['voters'])
                    and view['voters'] == sorted(assigned), 'runtime voter set differs from placement')
        else:
            require(view['voters'] is None, 'follower cannot supply leader-local replication evidence')
    require(observed == layout.placement(nodes), 'observed group/cell placement counts differ')
    return observed


def verify_resources(report, nodes):
    raft_storage.verify(report, nodes)
    resources = report['profile']['resources']
    width, memory = resources['node_cpus'], resources['node_memory_bytes']
    minimum = vm_requirements(nodes, resources)
    require(report['vm']['cpus'] >= minimum['cpus'] and report['vm']['memory_bytes'] >= minimum['memory_bytes'],
            'insufficient recorded VM resources')
    require(len(report['limits']) == nodes, 'missing container resource limits')
    tmpfs = {'/tmp': 'rw,noexec,nosuid,size=67108864'} if report.get('bounded_storage') else {}
    if report.get('bounded_storage'):
        require(len(report['storage_host_configs']) == nodes + 1, 'missing storage enforcement observations')
        for index, raw in enumerate(report['storage_host_configs']):
            expected = dict(tmpfs)
            if index == nodes:
                expected['/logs'] = 'rw,nosuid,nodev,size=33554432,uid=10001,gid=10001'
            require(raw['ReadonlyRootfs'] is True and raw['Tmpfs'] == expected
                    and raw['LogConfig'] == {'Type': 'json-file', 'Config': {'max-size': '5m', 'max-file': '2'}},
                    'readonly root, scratch or log bounds differ')
    voter_tmpfs = dict(tmpfs)
    if report.get('workspace_tmpfs'):
        voter_tmpfs[raft_storage.SCRATCH] = raft_storage.SCRATCH_OPTIONS
    for index, limits in enumerate(report['limits']):
        require(limits == {'NanoCpus': width * 10**9, 'CpusetCpus': node_cpuset(index, width), 'Memory': memory,
                           'MemorySwap': memory, 'Tmpfs': voter_tmpfs}, 'node resource limits differ')
    store_tmpfs = {**tmpfs, '/logs': 'rw,nosuid,nodev,size=33554432,uid=10001,gid=10001'} if tmpfs else {}
    require(report['store_limits'] == {'NanoCpus': 2 * 10**9, 'CpusetCpus': f'{nodes*width},{nodes*width+1}',
                                      'Memory': 4 * 1024**3, 'MemorySwap': 4 * 1024**3, 'Tmpfs': store_tmpfs},
            'object-store resource limits differ')


def verify_populations(rows, planned, profile):
    require(len(rows) == len(planned), 'missing physical group population')
    expected = {row['node']: row['replica_groups'] for row in planned}
    seen = set()
    for row in rows:
        node = row['node']
        require(type(node) is int and node in expected and node not in seen, 'invalid population node')
        seen.add(node)
        resources = row['sample']['resources']
        if profile.get('cell_schedule') == 'balanced':
            require(resources.get('execution_max_payload_bytes') == profile.get('max_payload_bytes', 16 * 1024**2),
                    'execution payload limit differs from profile')
        if 'sql_workers' in profile:
            require(resources.get('sql_workers') == profile['sql_workers'], 'SQL worker count differs from profile')
        groups = resources['physical_counts']
        for key, value in [('durable_groups', expected[node]), ('attached_groups', expected[node]), ('unattached_groups', 0), ('dormant_groups', 0), ('pending_groups', 0)]:
            require(type(groups.get(key)) is int and groups[key] == value, 'physical group population differs from placement')


def check_arrivals(profile):
    timing = profile['timing']
    rate = profile['arrival']['rate_per_second']
    count = sum(math.ceil(timing[key] * rate) for key in ('warmup_seconds', 'measurement_seconds'))
    if 'sustained' in profile:
        require(profile['sustained'] is True and profile.get('cell_schedule') == 'balanced'
                and timing['measurement_seconds'] == 1800 and timing['warmup_seconds'] <= 30
                and profile['cells'] == dict(active=1000, total=1000, per_group=20)
                and rate == 1020 and count <= 1_866_600
                and profile['slo']['min_completed_per_second'] >= 1000,
                'invalid sustained RF3 profile')
    else:
        require(count <= 1_000_000, 'local ledger analysis bound is one million arrivals')


class BalancedTraffic:
    """Account for every planned arrival and only credit replies within the window."""

    def __init__(self, profile):
        from raft_workload import arrival_count
        self.schedule = BalancedSchedule(profile)
        self.rate = profile['arrival']['rate_per_second']
        counts = {phase: arrival_count(profile['timing'][phase + '_seconds'], self.rate)
                  for phase in ('warmup', 'measurement')}
        check_arrivals(profile)
        self.seen = {phase: bytearray(count) for phase, count in counts.items()}
        self.seconds = profile['timing']['measurement_seconds']
        self.layout = profile_layout(profile)
        self.nodes = profile['topology']['nodes']
        self.ingress = [{'node': node, 'offered': 0, 'submitted': 0, 'in_window': 0,
                         'queries': 0, 'commands': 0} for node in range(1, self.nodes + 1)]
        self.completed = set()
        self.classes = {op: dict(offered=0, cells=set(), latency=[], minutes=[])
                        for op in ('query', 'command')}
        if profile.get('sustained'):
            for stats in self.classes.values():
                stats['minutes'] = [[0] * self.nodes for _ in range(30)]
        self.minutes = [0] * 30 if profile.get('sustained') else []

    def observe(self, event):
        kind = event['event']
        if kind not in ('invoke', 'reject', 'complete'):
            return
        phase, ordinal = event['id'].rsplit(':', 1)
        index = int(ordinal)
        require(phase in self.seen and phase == event['phase'] and 0 <= index < len(self.seen[phase])
                and ordinal == str(index) and event['scheduled_seconds'] == index / self.rate
                and self.schedule.arrival(index) == (event['cell'], event['operation']),
                'arrival differs from balanced schedule')
        if kind != 'complete':
            require(not self.seen[phase][index], 'duplicate arrival in balanced schedule')
            self.seen[phase][index] = 1
        if phase != 'measurement':
            return
        query = event['operation'] == 'query'
        target = self.layout.members(event['cell'], self.nodes)[int(query)]
        row = self.ingress[target-1]
        stats = self.classes[event['operation']]
        if kind != 'complete':
            stats['offered'] += 1
            row['offered'] += 1
            row['submitted'] += int(kind == 'invoke')
        elif event['status'] == 200 and event.get('outcome', 'completed') == 'completed':
            end = event['complete_seconds']
            require(type(end) in (float, int) and math.isfinite(end) and end >= event['scheduled_seconds'],
                    'invalid completion time')
            if end <= self.seconds:
                if self.minutes:
                    minute = min(int(end // 60), 29)
                    self.minutes[minute] += 1
                    stats['minutes'][minute][target-1] += 1
                stats['cells'].add(event['cell'])
                stats['latency'].append(1000 * (end - event['scheduled_seconds']))
                self.completed.add(event['cell'])
                row['in_window'] += 1
                row['queries' if query else 'commands'] += 1

    def summary(self):
        require(all(all(rows) for rows in self.seen.values()), 'incomplete balanced schedule')
        classes = {}
        for op, stats in self.classes.items():
            latencies = stats['latency']
            latencies.sort()
            n = len(latencies)
            classes[op] = dict(offered=stats['offered'], in_window=n, completed_cells=len(stats['cells']),
                               per_minute_by_planned_node=stats['minutes'],
                               latency_ms={q: latencies[math.ceil(n * f) - 1] if n else None
                                           for q, f in [('p50', .5), ('p95', .95), ('p99', .99), ('p99_9', .999)]})
        return {'by_operation': classes, 'planned_ingress': self.ingress, 'completed_cells': len(self.completed),
                **({'completions_per_minute': self.minutes} if self.minutes else {}),
                'in_window_per_second': sum(row['in_window'] for row in self.ingress) / self.seconds}


def verify_traffic(events, profile):
    """Bind the advertised durability/read path to raw responses and requests."""
    traffic = BalancedTraffic(profile) if profile.get('cell_schedule') == 'balanced' else None
    for event in events:
        if traffic is not None:
            traffic.observe(event)
        if profile.get('payload_pattern') == 'random_ascii' and event['event'] == 'invoke' and event['operation'] == 'command':
            from raft_workload import payload_for
            phase, ordinal = event['id'].rsplit(':', 1)
            payload = event['input']['payload']
            require(len(payload) in profile['write_bytes'] and payload == payload_for(profile, phase, int(ordinal), len(payload)),
                    'advertised payload pattern differs from ledger')
        if event['event'] == 'invoke' and event['operation'] == 'query':
            require(event['input']['consistency'] == profile['read_consistency'], 'query contract differs from profile')
        if event['event'] not in ('seed_complete', 'complete') or event['status'] != 200:
            continue
        verify_reply(event['response'], event['cell'], profile_layout(profile))
        if event['event'] == 'seed_complete' or event['operation'] == 'command':
            require(event['response']['durability'] == profile['durability'], 'acknowledged durability differs from profile')
        else:
            assigned = members(event['cell'], profile['topology']['nodes'], profile_layout(profile))
            served = event['response']['served_by']
            if profile['read_consistency'] == 'linearizable':
                require(type(served) is int and served in assigned,
                        'linearizable query did not execute on an assigned voter')
            else:
                require(served == assigned[1], 'measured query did not execute on the assigned follower')

    return traffic.summary() if traffic is not None else None


def verify_reply(reply, cell, layout):
    """Logical history is independent of the shared group's commit witness."""
    group = layout.group(cell)
    require(reply.get('cell') == f'{layout.class_name}:{cell}'
            and reply.get('incarnation') == bytes([4+layout.generation] * 16).hex(),
            'response belongs to another logical cell history')
    require(reply.get('group') == group['group']
            and reply.get('group_incarnation') == group['incarnation'],
            'response commit witness belongs to another physical history')
    for name in ('sequence', 'index', 'term'):
        require(type(reply.get(name)) is int and 0 < reply[name] < 2**64,
                'invalid response version or commit witness')
    require(isinstance(reply.get('version_token'), str) and reply['version_token'],
            'missing logical version token')
