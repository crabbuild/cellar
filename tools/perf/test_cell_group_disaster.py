# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""rustfs_disaster contract tests; synthetic evidence never counts as a measured run."""
import copy
import importlib.util
import itertools
import json
import hashlib
import ipaddress
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import Mock, patch

import cell_group_campaign as campaign
import cell_group_disaster as disaster
from cell_group_disaster_managed_docker import physical_host, replacement_engine, verify_placement
from cell_group_resources import Engine
from raft_run import read_json

ROOT = Path(__file__).resolve().parents[2]
CATALOG = ROOT / 'docs/design/multi-raft/cell-groups/profiles.json'
EXECUTABLE = 'e' * 64
REVISION = 'a' * 40
RUN = '4f1d9a52-8d0c-4f52-9a3e-2b6f6f8d7c11'


def frozen():
    return copy.deepcopy(next(row for row in read_json(CATALOG)['profiles'] if row['id'] == disaster.PROFILE))


def settings(cidr='10.246.0.0/18', profiles=CATALOG):
    return {'run_id': RUN, 'network_cidr': cidr, 'workload': {'seed': 7}, 'profiles_file': str(profiles),
            'profiles_sha256': campaign.digest(profiles), 'source_revision': REVISION, 'engine_id': 'engine',
            'image': 'sha256:' + 'c' * 64, 'rustfs_image': campaign.RUSTFS}


def paired_config(frozen_settings):
    return {**frozen_settings, 'context': 'colima-cellar-multi-raft-source', 'engine_id': 'engine-source',
            'port_base': 17800, 'disaster_replacement': {
                'context': 'colima-cellar-multi-raft-target', 'engine_id': 'engine-target',
                'rustfs_host': '192.168.5.2'}}


def replacement_preflight(settings):
    vm = {'os': 'linux', 'cpus': 8, 'memory': 32 * 1024**3}
    target = settings['disaster_replacement']
    return {'context': target['context'], 'engine_id': target['engine_id'],
            'vm': vm, 'build': {'binary_sha256': EXECUTABLE}}


def write_placement(directory, configuration, scenario, record):
    source = Engine(configuration['context'], configuration['engine_id'])
    target = replacement_engine(configuration)
    voters, process = {}, 0
    for row in record['authority']:
        if row['event'] != 'launch':
            continue
        generation = row['generation']
        slot, container, volume = row['node'] - 1, row['container'], row['volume']
        host = str(ipaddress.ip_network(scenario['subnet'])[11 + 10 * generation + slot])
        retained = []
        for epoch in range(1, 2 + generation):
            process += 1
            identity = generation * 10 + slot
            boot = {'node': [identity + 1] * 16, 'disk': [identity + 6] * 16,
                    'process': [process] * 16, 'epoch': epoch}
            value = {'container': container, 'volume': volume, 'boot': boot,
                     'process': bytes(boot['process']).hex(), 'cpu_max': ['100000', '100000'],
                     'memory_max': 3 * 1024**3, 'swap_max': 0, 'memory_current': 32,
                     'durable_bytes_used': 64, 'durable_bytes_available': 1024, 'durable_bytes': 512,
                     'profile_digest': 'c' * 64}
            data = json.dumps(value, sort_keys=True).encode()
            name = f'capacity-{hashlib.sha256(data).hexdigest()}.json'
            (directory / name).write_bytes(data)
            retained.append(name)
        voters[container] = {'generation': generation, 'slot': slot, 'volume': volume, 'name': volume,
                             'host': host, 'capacity': retained}

    def engine_record(engine, network):
        return {'context': engine.context, 'engine_id': engine.identity,
                'physical_host': physical_host(engine), 'network': network * 64}

    observed = {'observed_revision': 1}
    placement = {'format': 1, 'owner': scenario['owner'], 'relay': 'e' * 64,
                 'store_probe': {'source': observed, 'replacement': observed},
                 'source': engine_record(source, 'a'), 'replacement': engine_record(target, 'b'),
                 'voters': voters}
    campaign.save(directory / 'managed-docker.json', placement)
    fenced = [row['history'] for row in record['archive']]
    if scenario['publication'] == 'unpublished':
        fenced.extend(row['history'] for row in record['transition']['children'])
    declarations = {
        str(generation): sorted(f"{'1' * 64}/{'2' * 64}/" + history.replace(':', '/')
                                for history in histories)
        for generation, histories in enumerate((fenced,
                                                 [row['history'] for row in record['restore']['histories']]))
    }
    nodes = []
    for container, voter in voters.items():
        engine = placement['source' if voter['generation'] == 0 else 'replacement']
        boot = read_json(directory / voter['capacity'][0])['boot']
        nodes.append({key: voter[key] for key in ('generation', 'name', 'volume')} | {
            'container_id': container, 'identity': {
                'node': bytes(boot['node']).hex(), 'disk': bytes(boot['disk']).hex(),
                'physical_host': engine['physical_host']}})
    keys = ('node', 'disk', 'physical_host')
    campaign.save(directory / 'managed-launcher.json', {
        'format': 1, 'run_id': scenario['owner'], 'revoked': [0], 'deployments': declarations,
        'nodes': nodes, 'revoked_histories': declarations['0'], 'requests': {'3' * 64: {
            'intent_digest': '4' * 64, 'directory_digest': '5' * 64, 'generations': [0],
            'histories': declarations['0'],
            'writers': [[node['identity'][key] for key in keys] for node in nodes if node['generation'] == 0]}}})
    return placement


def small():
    """A structurally valid reduced profile for focused oracle cases."""
    profile = frozen()
    profile.update(cells=8, occupancies=[4], gate_occupancies=[4], duration_seconds=6,
                   offered_requests_per_second=10, repetitions=1)
    return profile


class Driver:
    """Deterministic stand-in for a correct scenario driver's raw evidence."""

    def __init__(self, cohort, scenario, *, docker_ids=False):
        self.cohort, self.scenario = cohort, scenario
        self.docker_ids = docker_ids
        self.cells = disaster.cell_names(cohort['cells'])
        self.clock = itertools.count(10**9, 10**6)
        self.ledger, self.authority, self.state, self.tokens, self.last = [], [], {}, {}, {}

    def event(self, **row):
        row.update(order=len(self.ledger) + 1, monotonic_ns=next(self.clock))
        self.ledger.append(row)
        return row

    def witness(self, **row):
        row['monotonic_ns'] = next(self.clock)
        self.authority.append(row)

    def container(self, name):
        return hashlib.sha256(name.encode()).hexdigest() if self.docker_ids else name

    def history(self, name):
        if self.docker_ids and self.scenario['namespace'] == 'managed':
            digest = hashlib.sha256(name.encode()).hexdigest()
            return digest[:32] + ':' + digest[32:]
        return name

    def build(self):
        cohort, scenario, cells = self.cohort, self.scenario, self.cells
        occupancy, nodes = cohort['occupancy'], cohort['nodes']
        ordered = disaster.routing_order(cells)
        groups = [{'history': self.history(f'source-{index}'), 'cells': ordered[index * occupancy:(index + 1) * occupancy],
                   'voters': [1 + (index + k) % nodes for k in range(3)]} for index in range(len(cells) // occupancy)]
        transition, sources = None, list(groups)
        if scenario['publication'] != 'none':
            parent = groups[cohort['split']['group']]
            middle = parent['cells'].index(cohort['split']['pivot'])
            children = [{'history': self.history(f'child-{index}'), 'cells': part, 'voters': [1 + (index + k + 2) % nodes for k in range(3)]}
                        for index, part in enumerate((parent['cells'][:middle], parent['cells'][middle:]))]
            transition = {'parent': parent['history'], 'pivot': cohort['split']['pivot'], 'children': children,
                          'published': scenario['publication'] == 'published'}
            if transition['published']:
                sources = [row for row in groups if row is not parent] + children
        owner = {cell: row['history'] for row in groups for cell in row['cells']}
        self.event(event='platform', platform='docker')
        for cell in cells:
            self.event(event='enroll', cell=cell, outcome='acknowledged', value=0)
            self.state[cell] = 0
        for index in range(1, nodes + 1):
            self.witness(event='launch', generation=0, container=self.container(f'old-{index}'), volume=f'old-disk-{index}', node=index)
        self.event(event='window', edge='start')
        for index, (cell, operation) in enumerate(disaster.trace(scenario['seed'], scenario['name'], scenario['arrivals'], cells)):
            identifier = f'load-{index}'
            if operation == 'write':
                self.event(event='invoke', id=identifier, cell=cell, phase='load', operation='write', index=index,
                           identity=f'{cell}/session/{index}', delta=1)
                self.state[cell] += 1
                token = f'token-{cell}-{self.state[cell]}'
                self.event(event='complete', id=identifier, outcome='acknowledged', value=self.state[cell],
                           version=self.state[cell] + 1, durability='s3', history=owner[cell], token=token)
                self.tokens[cell], self.last[cell] = token, (identifier, f'{cell}/session/{index}')
            else:
                self.event(event='invoke', id=identifier, cell=cell, phase='load', operation='read', index=index,
                           consistency='linearizable')
                self.event(event='complete', id=identifier, outcome='acknowledged', value=self.state[cell],
                           version=self.state[cell] + 1, history=owner[cell])
        self.clock = itertools.count(self.ledger[-1]['monotonic_ns'] + scenario['load_seconds'] * 10**9, 10**6)
        self.event(event='window', edge='stop')
        self.witness(event='inventory', generation=0,
                     containers=[{'container': self.container(f'old-{n}'), 'volume': f'old-disk-{n}'} for n in range(1, nodes + 1)])
        for index in range(1, nodes + 1):
            self.witness(event='fenced', container=self.container(f'old-{index}'), volume=f'old-disk-{index}',
                         container_absent=True, disk_absent=True)
        for index in range(1, nodes + 1):
            self.witness(event='restart_probe', container=self.container(f'old-{index}'), accepted=False)
        for index in range(1, nodes + 1):
            self.witness(event='launch', generation=1, container=self.container(f'new-{index}'), volume=f'new-disk-{index}', node=index)
        histories = [{'history': self.history('restored-' + row['history']), 'source': row['history'], 'cells': row['cells'],
                      'voters': row['voters']} for row in sources]
        restored = {cell: row for row in histories for cell in row['cells']}
        baseline = dict(self.state) if scenario['namespace'] == 'managed' else dict.fromkeys(cells, 0)
        replicas = self.replicas(restored, baseline)
        for cell, (identifier, command) in self.last.items():
            replay = self.event(event='invoke', id=f'replay-{cell}', cell=cell, phase='restored', operation='replay',
                                identity=command, of=identifier)
            original = next(row for row in self.ledger if row['event'] == 'complete' and row['id'] == identifier)
            self.event(event='complete', id=replay['id'], outcome='acknowledged', value=original['value'],
                       durability='s3', history=restored[cell]['history'])
        for row in histories:
            cell = row['cells'][0]
            self.event(event='invoke', id=f'fresh-{cell}', cell=cell, phase='restored', operation='write',
                       identity=f'{cell}/fresh', delta=1)
            self.state[cell] += 1
            self.event(event='complete', id=f'fresh-{cell}', outcome='acknowledged', value=self.state[cell],
                       version=self.state[cell] - baseline[cell] + 1, durability='s3', history=row['history'],
                       token=f'fresh-{cell}')
            self.event(event='invoke', id=f'read-{cell}', cell=cell, phase='restored', operation='read',
                       consistency='linearizable')
            self.event(event='complete', id=f'read-{cell}', outcome='acknowledged', value=self.state[cell],
                       version=self.state[cell] - baseline[cell] + 1, history=row['history'])
        for index in range(1, nodes + 1):
            self.witness(event='restart', container=self.container(f'new-{index}'))
        new = [self.container(f'new-{n}') for n in range(1, nodes + 1)]
        record = {
            'format': 1, 'platform': 'docker', 'scenario': scenario['name'], 'namespace': scenario['namespace'],
            'publication': scenario['publication'], 'image_mode': cohort['image_mode'], 'owner': scenario['owner'],
            'network': scenario['subnet'], 'executable_sha256': EXECUTABLE, 'groups': groups, 'transition': transition,
            'archive': [{'history': row['history'], 'acknowledged_index': 40, 'archived_index': 41,
                         'reclaimed_index': 12 if scenario['reclaimed'] else 0} for row in sources],
            'authority': self.authority,
            'restore': {'histories': histories, 'replicas': replicas, 'retained': self.replicas(restored, baseline),
                        'old_tokens': [{'cell': cell, 'token': token, 'accepted': False}
                                       for cell, token in self.tokens.items()],
                        'callbacks': dict.fromkeys(new, 0), 'peer_seed_bytes': dict.fromkeys(new, 0)},
            'resources': {name: {'memory_peak': 1024**3, 'memory_max': 3 * 1024**3}
                          for name in [self.container(f'old-{n}') for n in range(1, nodes + 1)] + new},
            'stops': [{'container': name, 'joined': True, 'exit_code': 0, 'oom_killed': False}
                      for name in new + new],
            'errors': []}
        return record, self.ledger

    def replicas(self, restored, baseline):
        return [{'cell': cell, 'node': node, 'history': row['history'], 'value': self.state[cell],
                 'version': self.state[cell] - baseline[cell] + 1}
                for cell, row in restored.items() for node in row['voters']]


def write(directory, record, ledger):
    directory.mkdir(parents=True)
    (directory / 'evidence.json').write_text(json.dumps(record))
    (directory / 'ledger.jsonl').write_text(''.join(json.dumps(row) + '\n' for row in ledger))


class Plan(unittest.TestCase):
    def test_frozen_profile_plans_six_fenced_scenarios_per_cohort(self):
        rows = disaster.plan(settings(), frozen())
        self.assertEqual([(row['repetition'], row['image_mode']) for row in rows],
                         [(rep, mode) for rep in (1, 2, 3) for mode in ('materialized', 'extents')])
        scenarios = [spec for row in rows for spec in row['scenarios']]
        self.assertEqual(len(scenarios), 36)
        self.assertEqual({spec['name'] for spec in scenarios}, {spec['name'] for spec in disaster.SCENARIOS})
        self.assertEqual({(spec['load_seconds'], spec['arrivals']) for spec in scenarios}, {(150, 3000)})
        self.assertEqual(len({spec['owner'] for spec in scenarios}), 36)
        self.assertEqual(len({spec['subnet'] for spec in scenarios}), 36)
        # Ranges follow routing order, so group 0 is the first 64 routed cells
        # and splits at the 33rd of them, never at a name-ordered boundary.
        ordered = disaster.routing_order(disaster.cell_names(256))
        self.assertEqual({row['split']['pivot'] for row in rows}, {ordered[32]})
        self.assertNotEqual(ordered[:64], disaster.cell_names(64))
        self.assertEqual(sum(spec['reclaimed'] for spec in rows[0]['scenarios']), 2)

    def test_missing_replacement_refuses_after_planning_without_any_engine_call(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / 'profiles.json'
            path.write_text(json.dumps({'format': 1, 'profiles': [frozen()]}))
            engine = Mock()
            with self.assertRaisesRegex(ValueError, 'explicit replacement engine'):
                campaign.preflight(settings(profiles=path), disaster.PROFILE, engine)
            with self.assertRaisesRegex(ValueError, 'every fresh scenario'):
                campaign.preflight(settings('10.246.0.0/19', path), disaster.PROFILE, engine)
            self.assertEqual(engine.mock_calls, [])

    def test_paired_docker_engines_never_prove_independent_domains(self):
        profile = {**frozen(), 'topology': 'independent_hosts'}
        with self.assertRaisesRegex(ValueError, 'cannot prove independent failure domains'):
            disaster.plan(paired_config(settings()), profile)

    def test_structural_profile_changes_refuse_before_planning(self):
        for change in ({'occupancies': [32, 64], 'gate_occupancies': [32, 64]}, {'cells': 250},
                       {'duration_seconds': 901}, {'historical_control': True},
                       {'ratios': {'restored_cells': {'numerator': 'a', 'denominator': 'b'}}},
                       {'checks': {'restored_cells': {'min': 1, 'max': 256}}}, {'voters': 5}):
            profile = frozen()
            profile.update(change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                disaster.plan(settings(), profile)

    def test_arrival_trace_is_frozen_and_mixed(self):
        cells = disaster.cell_names(256)
        first = disaster.trace(8, 'managed-reclaimed', 3000, cells)
        self.assertEqual(first, disaster.trace(8, 'managed-reclaimed', 3000, cells))
        self.assertNotEqual(first, disaster.trace(8, 'managed-published', 3000, cells))
        writes = sum(operation == 'write' for _, operation in first)
        self.assertTrue(2300 < writes < 2500 and len({cell for cell, _ in first}) == 256)


class Scenario(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.cohort = disaster.plan(settings('10.246.0.0/20'), small())[0]

    def scenario(self, publication='none'):
        return next(spec for spec in self.cohort['scenarios'] if spec['publication'] == publication)

    def verify(self, change=None, publication='none'):
        scenario = self.scenario(publication)
        record, ledger = Driver(self.cohort, scenario).build()
        if change:
            change(record, ledger)
        directory = self.root / f'case-{len(list(self.root.iterdir()))}'
        write(directory, record, ledger)
        return disaster.verify_scenario(directory, self.cohort, scenario, EXECUTABLE)

    def test_correct_recovery_passes_every_safety_gate_in_each_publication_state(self):
        for publication in ('none', 'unpublished', 'published'):
            with self.subTest(publication=publication):
                metrics = self.verify(publication=publication)
                self.assertEqual({name: metrics[name] for name in disaster.SUMMED}, dict.fromkeys(disaster.SUMMED, 0))
                self.assertEqual((metrics['restored_cells'], metrics['erased_voter_disks']), (8, 5))
                self.assertEqual(metrics['peak_rss_limit_ratio'], 1 / 3)
                self.assertGreaterEqual(metrics['measured_seconds'], 1)

    def acknowledged(self, ledger, operation='write', phase='load'):
        invoked = {row['id']: row for row in ledger if row['event'] == 'invoke'}
        return [row for row in ledger if row['event'] == 'complete' and row['outcome'] == 'acknowledged'
                and invoked[row['id']]['operation'] == operation and invoked[row['id']]['phase'] == phase]

    def replica_rows(self, record, cell, kind='replicas'):
        return [row for row in record['restore'][kind] if row['cell'] == cell]

    def cell_of(self, ledger, completion):
        return next(row['cell'] for row in ledger if row['event'] == 'invoke' and row['id'] == completion['id'])

    def refuse(self, completion):
        for key in [key for key in completion if key not in ('order', 'monotonic_ns', 'event', 'id', 'outcome')]:
            del completion[key]
        completion['outcome'] = 'refused'

    def test_oracle_counts_lost_duplicate_stale_and_changed_receipts(self):
        def shift(cell, delta, kinds=('replicas', 'retained')):
            def change(record, ledger):
                name = cell(record, ledger)
                for kind in kinds:
                    for row in self.replica_rows(record, name, kind):
                        row['value'] += delta
            return change

        last = lambda record, ledger: self.cell_of(ledger, self.acknowledged(ledger)[-1])
        first = lambda record, ledger: self.cell_of(ledger, self.acknowledged(ledger)[0])

        def unwritten(record, ledger):
            # A restored cell with acknowledged load writes and no fresh write.
            fresh = {self.cell_of(ledger, row) for row in self.acknowledged(ledger, 'write', 'restored')}
            return next(self.cell_of(ledger, row) for row in self.acknowledged(ledger)
                        if self.cell_of(ledger, row) not in fresh)

        def stale(record, ledger):
            # The read follows an acknowledged fresh write on the restored history.
            self.acknowledged(ledger, 'read', 'restored')[0]['value'] = 0

        def phantom(record, ledger):
            self.acknowledged(ledger, 'read', 'restored')[0]['value'] += 10

        def receipt(record, ledger):
            self.acknowledged(ledger, 'replay', 'restored')[0]['value'] += 1

        def refused(record, ledger):
            self.refuse(self.acknowledged(ledger, 'replay', 'restored')[0])

        cases = [(shift(last, -1), 'lost_acknowledged_effects'), (shift(first, 1), 'duplicate_mutations'),
                 (shift(unwritten, -1, ('retained',)), 'lost_acknowledged_effects'),
                 (stale, 'stale_strong_reads'), (phantom, 'duplicate_mutations'),
                 (receipt, 'duplicate_mutations'), (refused, 'lost_acknowledged_effects')]
        for change, metric in cases:
            with self.subTest(change=getattr(change, '__qualname__', change)):
                self.assertGreaterEqual(self.verify(change)[metric], 1)

    def test_retried_refusals_and_published_children_are_not_violations(self):
        def retried(record, ledger):
            # A refused replay attempt, then the same identity returns its receipt.
            index = next(index for index, row in enumerate(ledger)
                         if row['event'] == 'invoke' and row['operation'] == 'replay')
            attempt = dict(ledger[index], id=ledger[index]['id'] + '-refused')
            refusal = {'event': 'complete', 'id': attempt['id'], 'outcome': 'refused',
                       'monotonic_ns': attempt['monotonic_ns']}
            ledger[index:index] = [attempt, refusal]
            for order, row in enumerate(ledger, 1):
                row['order'] = order

        def child(record, ledger):
            row = next(row for row in self.acknowledged(ledger)
                       if self.cell_of(ledger, row) in record['transition']['children'][0]['cells'])
            row['history'] = record['transition']['children'][0]['history']

        metrics = self.verify(retried)
        self.assertEqual({name: metrics[name] for name in disaster.SUMMED}, dict.fromkeys(disaster.SUMMED, 0))
        self.assertEqual(self.verify(child, 'published')['double_writers'], 0)
        self.assertEqual(self.verify(child, 'unpublished')['double_writers'], 1)

    def test_managed_version_proof_detects_borrowed_or_downgraded_versions(self):
        def borrowed_source_version(record, ledger):
            self.acknowledged(ledger)[0]['version'] += 1

        def downgraded_restored_version(record, ledger):
            self.acknowledged(ledger, 'read', 'restored')[0]['version'] = 1

        def borrowed_import_version(record, ledger):
            rows = record['restore']['replicas']
            cell = next(row['cell'] for row in rows if row['value'] > 0)
            for row in rows:
                if row['cell'] == cell:
                    row['version'] = row['value'] + 1

        def downgraded_retained_version(record, ledger):
            rows = record['restore']['retained']
            cell = next(row['cell'] for row in rows if row['version'] > 1)
            for row in rows:
                if row['cell'] == cell:
                    row['version'] = 1

        for change in (borrowed_source_version, downgraded_restored_version,
                       borrowed_import_version, downgraded_retained_version):
            with self.subTest(change=change.__name__):
                metrics = self.verify(change)
                self.assertEqual(metrics['restored_cells'], 8)
                self.assertGreater(metrics['unexpected_errors'], 0)

        def invalid_version(record, ledger):
            self.acknowledged(ledger)[0]['version'] = '2'

        with self.assertRaisesRegex(ValueError, 'invalid counter version'):
            self.verify(invalid_version)

    def test_authority_probe_and_restore_violations_are_counted(self):
        def token(record, ledger):
            record['restore']['old_tokens'][0]['accepted'] = True

        def restart(record, ledger):
            next(row for row in record['authority'] if row['event'] == 'restart_probe')['accepted'] = True

        def early(record, ledger):
            # Move the first new launch before the last fence; keep clocks ordered.
            rows = record['authority']
            launch = next(index for index, row in enumerate(rows) if row['event'] == 'launch' and row['generation'] == 1)
            last = max(index for index, row in enumerate(rows) if row['event'] == 'fenced')
            moved = rows.pop(launch)
            rows.insert(last, moved)
            clocks = sorted(row['monotonic_ns'] for row in rows)
            for row, clock in zip(rows, clocks):
                row['monotonic_ns'] = clock

        def late_refusal(record, ledger):
            rows = record['authority']
            launch = next(index for index, row in enumerate(rows) if row['event'] == 'launch' and row['generation'] == 1)
            self.assertEqual(rows[launch - 1]['event'], 'restart_probe')
            rows.insert(launch, rows.pop(launch - 1))
            rows[launch]['monotonic_ns'] = rows[launch - 1]['monotonic_ns']

        def old_history(record, ledger):
            self.acknowledged(ledger, 'write', 'restored')[0]['history'] = 'source-1'

        def peer(record, ledger):
            record['restore']['peer_seed_bytes']['new-2'] = 4096

        def callback(record, ledger):
            record['restore']['callbacks']['new-1'] = 1

        def disagree(record, ledger):
            record['restore']['replicas'][0]['value'] += 7

        def unjoined(record, ledger):
            record['stops'][0]['joined'] = False

        def downgraded(record, ledger):
            self.acknowledged(ledger)[0]['durability'] = 'quorum'

        def kept_disk(record, ledger):
            next(row for row in record['authority'] if row['event'] == 'fenced')['disk_absent'] = False

        def escaped(record, ledger):
            # An old-generation launch after the inventory escapes the fence.
            rows = record['authority']
            index = next(index for index, row in enumerate(rows) if row['event'] == 'inventory') + 1
            rows.insert(index, {'event': 'launch', 'monotonic_ns': rows[index - 1]['monotonic_ns'],
                                'generation': 0, 'container': 'old-late', 'volume': 'old-disk-late', 'node': 1})
            record['resources']['old-late'] = {'memory_peak': 1, 'memory_max': 2}

        cases = [(token, 'old_token_acceptances'), (restart, 'old_host_restart_acceptances'),
                 (early, 'double_writers'), (late_refusal, 'double_writers'),
                 (old_history, 'double_writers'), (peer, 'peer_seed_bytes'),
                 (callback, 'restored_receipt_callbacks'), (unjoined, 'unjoined_owners'),
                 (downgraded, 'unexpected_errors'), (kept_disk, 'double_writers'), (escaped, 'double_writers')]
        for change, metric in cases:
            with self.subTest(change=change.__name__):
                self.assertGreaterEqual(self.verify(change)[metric], 1)
        self.assertEqual(self.verify(disagree)['restored_cells'], 7)
        self.assertEqual(self.verify(kept_disk)['erased_voter_disks'], 4)

    def test_missing_or_fabricated_evidence_refuses_instead_of_counting_zero(self):
        def drop(key, index=0):
            return lambda record, ledger: record['restore'][key].pop(index)

        def unmeasured(key):
            return lambda record, ledger: record['restore'][key].pop('new-3')

        def trace(record, ledger):
            row = next(row for row in ledger if row.get('index') == 0)
            row['cell'] = next(cell for cell in disaster.cell_names(8) if cell != row['cell'])

        def short(record, ledger):
            stop = next(row for row in ledger if row.get('edge') == 'stop')
            start = next(row for row in ledger if row.get('edge') == 'start')
            stop['monotonic_ns'] = start['monotonic_ns'] + 10**6

        def archive(record, ledger):
            record['archive'][0]['archived_index'] = 39

        def reclaim(record, ledger):
            record['archive'][0]['reclaimed_index'] = 0

        def inventory(record, ledger):
            row = next(row for row in record['authority'] if row['event'] == 'inventory')
            row['containers'].pop()

        def gap(record, ledger):
            ledger.pop(3)

        def reused(record, ledger):
            record['restore']['histories'][0]['history'] = 'source-1'

        def omitted(record, ledger):
            record['restore']['histories'].pop()

        def executable(record, ledger):
            record['executable_sha256'] = 'f' * 64

        def replay(record, ledger):
            invoked = next(row for row in ledger if row['event'] == 'invoke' and row['operation'] == 'replay')
            completion = next(row for row in ledger if row['event'] == 'complete' and row['id'] == invoked['id'])
            ledger.remove(invoked)
            ledger.remove(completion)
            for order, row in enumerate(ledger, 1):
                row['order'] = order

        cases = [drop('old_tokens'), unmeasured('callbacks'), unmeasured('peer_seed_bytes'), trace, short,
                 archive, reclaim, inventory, gap, reused, omitted, executable, replay]
        for change in cases:
            with self.subTest(change=getattr(change, '__name__', change)), self.assertRaises(ValueError):
                self.verify(change)


class ManagedPlacement(unittest.TestCase):
    def test_managed_placement_refuses_engine_store_and_capacity_substitution(self):
        config = paired_config(settings())
        cohort = disaster.plan(config, small())[0]
        scenario = cohort['scenarios'][0]
        evidence, _ = Driver(cohort, scenario, docker_ids=True).build()
        witness = disaster.authority(evidence['authority'], cohort)
        resources = evidence['resources']
        target = replacement_preflight(config)
        checked = {'replacement': target, 'build': target['build']}
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            placement = write_placement(directory, config, scenario, evidence)
            capacity = verify_placement(directory, config, checked, scenario, witness, resources)
            self.assertEqual(len(capacity), 3 * cohort['nodes'])
            mutations = [
                ('engine or physical host', lambda row: row['replacement'].update(row['source'])),
                ('did not read the source', lambda row: row['store_probe']['replacement'].update(observed_revision=2)),
                ('pinned slot and generation', lambda row: next(iter(row['voters'].values())).update(generation=1)),
            ]
            for error, mutate in mutations:
                with self.subTest(error=error):
                    changed = copy.deepcopy(placement)
                    # The fixture's initial matching observations share a value before serialization.
                    changed['store_probe']['replacement'] = dict(placement['store_probe']['replacement'])
                    mutate(changed)
                    campaign.save(directory / 'managed-docker.json', changed)
                    with self.assertRaisesRegex(ValueError, error):
                        verify_placement(directory, config, checked, scenario, witness, resources)
            campaign.save(directory / 'managed-docker.json', placement)
            (directory / capacity[0]).write_text('{}')
            with self.assertRaisesRegex(ValueError, 'capacity evidence was changed'):
                verify_placement(directory, config, checked, scenario, witness, resources)


class Stop(unittest.TestCase):
    def test_stop_uses_retained_engines_and_only_started_scenario_ownership(self):
        configuration = paired_config(settings())
        profile = small()
        planned = disaster.plan(configuration, profile)
        scenario = planned[0]['scenarios'][0]
        record = {'format': 1, 'profile': disaster.PROFILE, 'settings': configuration,
                  'preflight': {'profile': profile, 'cohorts': planned,
                                'replacement': replacement_preflight(configuration)},
                  'cohorts': [{'plan': planned[0], 'scenarios': {scenario['name']: 'started'}}]}
        owner = scenario['owner']
        engines = {}
        for generation, engine_info in enumerate((configuration, configuration['disaster_replacement'])):
            container = str(generation + 1) * 64
            running = {container}
            def invoke(*args, running=running, container=container, engine_info=engine_info):
                if args == ('info', '--format', '{{.ID}}'):
                    return engine_info['engine_id']
                if args == ('ps', '-q', '--no-trunc', '--filter', 'label=' + disaster.DRIVER_LABEL + '=' + owner):
                    return ' '.join(running)
                if args == ('inspect', container):
                    return json.dumps([{'Id': container, 'Config': {'Labels': {disaster.DRIVER_LABEL: owner}},
                                        'State': {'Running': bool(running)}}])
                if args == ('stop', '--time', '60', container):
                    running.remove(container)
                    return container
                self.fail(f'unexpected Docker operation {args}')
            engines[engine_info['context']] = Engine(engine_info['context'], engine_info['engine_id'], invoke)
        def engine_for(context, identity):
            engine = engines[context]
            self.assertEqual(engine.identity, identity)
            return engine
        with patch.object(disaster, 'Engine', side_effect=engine_for), patch(
                'cell_group_disaster_managed_docker.Engine', side_effect=engine_for):
            self.assertEqual(disaster.stop(record), [
                {'context': configuration['disaster_replacement']['context'], 'scenario': scenario['name'],
                 'container': '2' * 64},
                {'context': configuration['context'], 'scenario': scenario['name'], 'container': '1' * 64}])
            self.assertEqual(disaster.stop(record), [])
            record['cohorts'][0]['scenarios']['unknown'] = 'started'
            with self.assertRaisesRegex(ValueError, 'retained disaster scenario differs'):
                disaster.stop(record)


class Report(unittest.TestCase):
    """Full-size synthetic run through export and the actual acceptance checker."""

    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location('cell_group_plan', ROOT / 'docs/design/multi-raft/cell-groups/plan.py')
        cls.plan = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.plan)
        cls.temporary = tempfile.TemporaryDirectory()
        frozen_settings = paired_config(settings())
        cls.profile = campaign.selected_profile(frozen_settings, disaster.PROFILE)
        planned = disaster.plan(frozen_settings, cls.profile)
        cls.base = Path(cls.temporary.name).resolve() / 'base' / RUN
        for cohort in planned:
            for scenario in cohort['scenarios']:
                directory = cls.base / f"cohort-{cohort['ordinal']:03}/scenario-{scenario['name']}"
                record, ledger = Driver(cohort, scenario, docker_ids=True).build()
                write(directory, record, ledger)
                if scenario['namespace'] == 'managed':
                    write_placement(directory, frozen_settings, scenario, record)
        campaign.save(cls.base / 'campaign.json', {
            'format': 1, 'settings': frozen_settings, 'profile': disaster.PROFILE, 'completed': True,
            'preflight': {'profile': cls.profile, 'cohorts': planned, 'build': {'binary_sha256': EXECUTABLE},
                          'replacement': replacement_preflight(frozen_settings),
                          'vm': {'os': 'linux', 'cpus': 8, 'memory': 32 * 1024**3},
                          'source_manifest': {'fixture': 'source'}},
            'cohorts': [{'plan': cohort, 'completed': True} for cohort in planned]})
        campaign.save(cls.base / 'receipt.json', {'format': 1, 'artifacts': campaign.artifacts(cls.base)})

    @classmethod
    def tearDownClass(cls):
        cls.temporary.cleanup()

    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name).resolve()
        for target in (campaign.source_manifest, campaign.committed_manifest):
            patcher = patch.object(campaign, target.__name__, return_value={'fixture': 'source'})
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_qualified_run_exports_a_report_accepted_by_the_plan_checker(self):
        item = disaster.export(self.base, self.root / '.cellar/evidence/rustfs-disaster', self.root)
        report = read_json(self.root / item['path'])
        self.assertEqual(report['metrics']['restored_cells'], 256)
        self.assertEqual(report['metrics']['scenarios_completed'], 6)
        digest = campaign.digest(CATALOG)
        self.plan.check_profile(report, self.profile, digest, REVISION, self.root, EXECUTABLE)
        tampered = copy.deepcopy(report)
        tampered['metrics']['lost_acknowledged_effects'] = 1
        for changed, executable in ((tampered, EXECUTABLE), (report, 'd' * 64)):
            with self.assertRaises(self.plan.PlanError):
                self.plan.check_profile(changed, self.profile, digest, REVISION, self.root, executable)
        with self.assertRaisesRegex(ValueError, 'fresh directory inside'):
            disaster.export(self.base, self.root / '.cellar/evidence/rustfs-disaster', self.root)

    def test_a_single_lost_effect_keeps_the_run_retained_but_unexported(self):
        run = self.root / 'data' / RUN
        shutil.copytree(self.base, run)
        scenario = run / 'cohort-005/scenario-unmanaged-published/evidence.json'
        record = read_json(scenario)
        for kind in ('replicas', 'retained'):
            for row in record['restore'][kind]:
                if row['cell'] == 'Counter:c00200':
                    row['value'] -= 1
        scenario.write_text(json.dumps(record))
        with self.assertRaisesRegex(ValueError, 'drifted'):
            campaign.verify(run)
        campaign.save(run / 'receipt.json', {'format': 1, 'artifacts': campaign.artifacts(run)})
        # This cell has no fresh write, so one lost increment implies no duplicate.
        with self.assertRaisesRegex(ValueError, 'not qualified: lost_acknowledged_effects$'):
            disaster.export(run, self.root / '.cellar/evidence/rustfs-disaster', self.root)
        self.assertFalse((self.root / '.cellar/evidence/rustfs-disaster').exists())

    def test_exported_index_requires_all_physical_scenario_ledgers(self):
        item = disaster.export(self.base, self.root / 'evidence', self.root)
        report = read_json(self.root / item['path'])
        index = report['artifacts']['ledger']
        path = self.root / index['path']
        original = read_json(path)
        ledgers = original['ledgers']
        self.assertEqual(len(ledgers), 36)

        def check():
            self.plan.check_profile(report, self.profile, campaign.digest(CATALOG), REVISION, self.root, EXECUTABLE)

        check()
        for row in (ledgers[0], ledgers[-1]):
            witness = self.root / row['path']
            data = witness.read_bytes()
            witness.unlink()
            with self.assertRaisesRegex(self.plan.PlanError, 'Missing/empty artifact'):
                check()
            witness.write_bytes(data + b' ')
            with self.assertRaisesRegex(self.plan.PlanError, 'Artifact hash mismatch'):
                check()
            witness.write_bytes(data)
        for mutation, reason in ((ledgers[:-1], 'Incomplete disaster ledger matrix'),
                                 (ledgers + ledgers[:1], 'duplicate disaster ledger'),
                                 ([{**ledgers[1], 'scenario': ledgers[0]['scenario']}, *ledgers[1:]],
                                  'ledger path differs')):
            campaign.save(path, {**original, 'ledgers': mutation})
            index['sha256'] = campaign.digest(path)
            with self.assertRaisesRegex(self.plan.PlanError, reason):
                check()

    def test_plan_checker_refuses_missing_modified_or_incomplete_managed_evidence(self):
        item = disaster.export(self.base, self.root / 'evidence', self.root)
        report = read_json(self.root / item['path'])
        topology_artifact = report['artifacts']['topology']
        path = self.root / topology_artifact['path']
        topology = read_json(path)
        observations = topology['managed_deployments'][0]['observations']

        def check():
            self.plan.check_profile(report, self.profile, campaign.digest(CATALOG), REVISION, self.root, EXECUTABLE)

        for item in observations[:3]:
            witness = self.root / item['path']
            original = witness.read_bytes()
            with self.subTest(artifact=witness.name):
                witness.unlink()
                with self.assertRaisesRegex(self.plan.PlanError, 'Missing/empty artifact'):
                    check()
                witness.write_bytes(original + b' ')
                with self.assertRaisesRegex(self.plan.PlanError, 'Artifact hash mismatch'):
                    check()
                witness.write_bytes(original)

        incomplete = copy.deepcopy(topology)
        incomplete['managed_deployments'][0]['observations'].pop(2)
        campaign.save(path, incomplete)
        topology_artifact['sha256'] = campaign.digest(path)
        with self.assertRaisesRegex(self.plan.PlanError, 'Missing/duplicate managed Docker boot capacity'):
            check()

        topology['managed_deployments'].pop()
        campaign.save(path, topology)
        topology_artifact['sha256'] = campaign.digest(path)
        with self.assertRaisesRegex(self.plan.PlanError, 'Incomplete managed Docker deployment matrix'):
            check()

    def test_rehashed_run_refuses_a_launcher_that_did_not_revoke_the_source(self):
        run = self.root / 'data' / RUN
        shutil.copytree(self.base, run)
        journal = run / 'cohort-000/scenario-managed-reclaimed/managed-launcher.json'
        record = read_json(journal)
        for revoked in ([], [False]):
            with self.subTest(revoked=revoked):
                record['revoked'] = revoked
                campaign.save(journal, record)
                campaign.save(run / 'receipt.json', {'format': 1, 'artifacts': campaign.artifacts(run)})
                with self.assertRaisesRegex(ValueError, 'did not revoke the source generation'):
                    disaster.export(run, self.root / 'evidence', self.root)
                self.assertFalse((self.root / 'evidence').exists())

    def test_managed_rss_limit_must_match_independent_boot_evidence(self):
        run = self.root / 'data' / RUN
        shutil.copytree(self.base, run)
        scenario = run / 'cohort-000/scenario-managed-reclaimed/evidence.json'
        record = read_json(scenario)
        resource = next(iter(record['resources'].values()))
        resource.update(memory_peak=3 * 1024**3, memory_max=12 * 1024**3)
        campaign.save(scenario, record)
        campaign.save(run / 'receipt.json', {'format': 1, 'artifacts': campaign.artifacts(run)})
        with self.assertRaisesRegex(ValueError, 'sampled memory limit differs from managed boot cgroup'):
            disaster.export(run, self.root / 'evidence', self.root)
        self.assertFalse((self.root / 'evidence').exists())

    def test_campaign_verify_routes_lifecycle_runs_to_the_disaster_verifier(self):
        (self.root / 'campaign.json').write_text(json.dumps({'profile': disaster.PROFILE}))
        with patch.object(disaster, 'verify', return_value={'verified': True}) as verify:
            self.assertEqual(campaign.verify(self.root), {'verified': True})
        verify.assert_called_once_with(self.root)


if __name__ == '__main__':
    unittest.main()
