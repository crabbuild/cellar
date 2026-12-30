# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Shared CG-13 driver machinery against the independent verifier.

An in-memory counter deployment stands in for Docker. These tests establish
that the ledger, load generator and evidence record satisfy the verifier's
contract; they are not a measured run.
"""
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch

import cell_group_campaign as campaign
import cell_group_disaster as disaster
import cell_group_disaster_driver as driver
import cell_group_disaster_managed_docker as managed_docker
from test_cell_group_disaster import (Driver, EXECUTABLE, RUN, frozen, paired_config, replacement_preflight,
                                      settings, small, write, write_placement)


class Memory:
    """RF3 counters whose every acknowledged write survives restoration."""

    def __init__(self, owners):
        self.owners, self.values = dict(owners), dict.fromkeys(owners, 0)
        self.baseline = dict(self.values)
        self.receipts, self.lock = {}, threading.Lock()

    def version(self, cell):
        return self.values[cell] - self.baseline[cell] + 1

    def write(self, cell, identity):
        with self.lock:
            self.values[cell] += 1
            value, history = self.values[cell], self.owners[cell]
            self.receipts[identity] = value
            return {'value': value, 'version': self.version(cell), 'durability': 's3', 'history': history,
                    'token': f'{history}/{cell}/{value}'}

    def read(self, cell):
        with self.lock:
            return {'value': self.values[cell], 'version': self.version(cell), 'history': self.owners[cell]}

    def replay(self, cell, identity):
        with self.lock:
            return {'value': self.receipts[identity], 'durability': 's3', 'history': self.owners[cell]}

    def probe(self, cell, token):
        return token.startswith(self.owners[cell] + '/')

    def replicas(self, histories):
        with self.lock:
            return [{'cell': cell, 'node': node, 'history': row['history'], 'value': self.values[cell],
                     'version': self.version(cell)} for row in histories for cell in row['cells']
                    for node in row['voters']]


def scenario_run(directory, cohort, scenario, backend=Memory, workers=64):
    """A correct scenario through the shared machinery, with simulated authority."""
    directory.mkdir(parents=True)
    groups, children = driver.layout(cohort)
    source = [{'history': f'g{index}', 'cells': row['cells'], 'voters': row['slots']}
              for index, row in enumerate(groups)]
    lineage = [{'history': f'g0-child{index}', 'cells': row['cells'], 'voters': row['slots']}
               for index, row in enumerate(children)]
    published = scenario['publication'] == 'published'
    sources = source[1:] + lineage if published else source
    owners = {cell: row['history'] for row in sources for cell in row['cells']}
    evidence = driver.Evidence(directory, cohort, scenario, EXECUTABLE, 'docker')
    evidence.record['groups'] = source
    if scenario['publication'] != 'none':
        evidence.record['transition'] = {'parent': 'g0', 'pivot': cohort['split']['pivot'],
                                         'children': lineage, 'published': published}
    witness, ledger = driver.Witness(), driver.Ledger(directory / 'ledger.jsonl', 'docker')
    memory = backend(owners)
    operations = driver.Operations(ledger, memory, evidence.record['errors'])
    nodes = range(1, cohort['nodes'] + 1)
    for node in nodes:
        witness.record('launch', generation=0, container=f'old-{node}', volume=f'old-disk-{node}', node=node)
    cells = disaster.cell_names(cohort['cells'])
    for cell in cells:
        ledger.append('enroll', cell=cell, outcome='acknowledged', value=0)
    trace = disaster.trace(scenario['seed'], scenario['name'], scenario['arrivals'], cells)
    driver.Load(operations, cohort['rate'], workers).run(trace, scenario['load_seconds'])
    evidence.record['archive'] = [{'history': row['history'], 'acknowledged_index': 9, 'archived_index': 9,
                                   'reclaimed_index': 3 if scenario['reclaimed'] else 0} for row in sources]
    witness.record('inventory', generation=0,
                   containers=[{'container': f'old-{node}', 'volume': f'old-disk-{node}'} for node in nodes])
    for node in nodes:
        witness.record('fenced', container=f'old-{node}', volume=f'old-disk-{node}',
                       container_absent=True, disk_absent=True)
        witness.record('restart_probe', container=f'old-{node}', accepted=False)
    for node in nodes:
        witness.record('launch', generation=1, container=f'new-{node}', volume=f'new-disk-{node}', node=node)
    histories = [{'history': 'r-' + row['history'], 'source': row['history'], 'cells': row['cells'],
                  'voters': row['voters']} for row in sources]
    memory.owners = {cell: row['history'] for row in histories for cell in row['cells']}
    if scenario['namespace'] == 'managed':
        memory.baseline = dict(memory.values)
    first = memory.replicas(histories)
    restored = driver.Restored(operations, cells)
    restored.replays()
    tokens = restored.old_tokens(memory.probe)
    restored.fresh()
    restored.reads()
    for node in nodes:
        witness.record('restart', container=f'new-{node}')
    new = [f'new-{node}' for node in nodes]
    evidence.record['restore'] = {'histories': histories, 'replicas': first, 'retained': memory.replicas(histories),
                                  'old_tokens': tokens, 'callbacks': dict.fromkeys(new, 0),
                                  'peer_seed_bytes': dict.fromkeys(new, 0)}
    evidence.record['resources'] = {name: {'memory_peak': 2**30, 'memory_max': 3 * 2**30}
                                    for name in [f'old-{node}' for node in nodes] + new}
    evidence.record['stops'] = [{'container': name, 'joined': True, 'exit_code': 0, 'oom_killed': False}
                                for name in new]
    evidence.save(witness)
    ledger.close()
    return evidence.record


class Machinery(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.cohort = disaster.plan(settings('10.246.0.0/20'), small())[0]

    def spec(self, publication):
        return next(row for row in self.cohort['scenarios'] if row['publication'] == publication)

    def test_frozen_layout_places_groups_on_rotating_slots(self):
        cohort = disaster.plan(settings(), frozen())[0]
        groups, children = driver.layout(cohort)
        ordered = disaster.routing_order(disaster.cell_names(256))
        self.assertEqual([row['slots'] for row in groups], [[1, 2, 3], [2, 3, 4], [3, 4, 5], [4, 5, 1]])
        self.assertEqual([row['cells'] for row in groups], [ordered[64 * g:64 * (g + 1)] for g in range(4)])
        self.assertEqual([row['cells'][0] for row in children], [ordered[0], cohort['split']['pivot']])
        self.assertEqual([row['slots'] for row in children], [[1, 2, 3], [1, 2, 3]])

    def test_correct_deployment_passes_the_verifier_in_every_publication_state(self):
        for publication in ('none', 'unpublished', 'published'):
            with self.subTest(publication=publication):
                spec = self.spec(publication)
                directory = self.root / publication
                scenario_run(directory, self.cohort, spec)
                metrics = disaster.verify_scenario(directory, self.cohort, spec, EXECUTABLE)
                self.assertEqual({name: metrics[name] for name in disaster.SUMMED},
                                 dict.fromkeys(disaster.SUMMED, 0))
                self.assertEqual(metrics['restored_cells'], self.cohort['cells'])
                self.assertGreaterEqual(metrics['measured_seconds'], spec['load_seconds'])

    def test_unclassified_failures_are_counted_not_hidden(self):
        class Lossy(Memory):
            def write(self, cell, identity):
                reply = super().write(cell, identity)
                if reply['value'] == 1 and cell.endswith('1'):
                    raise RuntimeError('reply decoding failed')
                return reply

        spec = self.spec('none')
        record = scenario_run(self.root / 'lossy', self.cohort, spec, Lossy)
        metrics = disaster.verify_scenario(self.root / 'lossy', self.cohort, spec, EXECUTABLE)
        self.assertGreater(metrics['unexpected_errors'], 0)
        self.assertEqual(metrics['unexpected_errors'], len(record['errors']) * 2)

    def test_refusals_and_ambiguity_are_recorded_with_their_outcomes(self):
        ledger = driver.Ledger(self.root / 'classified.jsonl', 'docker')

        class Backend:
            def write(self, cell, identity):
                raise {'a': driver.Refused, 'b': driver.Ambiguous}[cell]()

        errors = []
        operations = driver.Operations(ledger, Backend(), errors)
        for cell in 'ab':
            operations.call('op-' + cell, cell, 'load', 'write', driver.new_identity(), {'index': 0})
        ledger.close()
        rows = [json.loads(line) for line in (self.root / 'classified.jsonl').read_text().splitlines()]
        self.assertEqual([row['outcome'] for row in rows if row['event'] == 'complete'], ['refused', 'ambiguous'])
        self.assertEqual([row['order'] for row in rows], list(range(1, 6)))
        self.assertEqual(rows[0], {**rows[0], 'event': 'platform', 'platform': 'docker'})
        self.assertEqual(errors, [])
        self.assertEqual(operations.latest, {})

    def test_saturated_workers_reject_arrivals_instead_of_delaying_them(self):
        release = threading.Event()

        class Slow(Memory):
            def write(self, cell, identity):
                release.wait(5)
                return super().write(cell, identity)

        cells = ['Counter:c00000']
        ledger = driver.Ledger(self.root / 'saturated.jsonl', 'docker')
        operations = driver.Operations(ledger, Slow({cells[0]: 'g0'}), [])
        threading.Timer(0.6, release.set).start()
        stop = driver.Load(operations, rate=20, workers=2).run([(cells[0], 'write')] * 10, 0.5)
        ledger.close()
        rows = [json.loads(line) for line in (self.root / 'saturated.jsonl').read_text().splitlines()]
        self.assertEqual(sum(row['event'] == 'reject' for row in rows), 8)
        self.assertEqual(sum(row['event'] == 'invoke' for row in rows), 2)
        self.assertEqual(sorted(row['index'] for row in rows if row['event'] in ('invoke', 'reject')), list(range(10)))
        offered = [row['monotonic_ns'] for row in rows if row['event'] in ('invoke', 'reject')]
        self.assertLess(offered[-1] - offered[0], 0.5e9 + 0.2e9)
        start = next(row for row in rows if row['event'] == 'window')
        self.assertGreaterEqual(stop['monotonic_ns'] - start['monotonic_ns'], 0.5e9)

    def test_replay_and_probe_use_the_latest_write_in_invocation_order(self):
        gate = threading.Event()

        class Reordered(Memory):
            def write(self, cell, identity):
                if identity.startswith('0' * 32):
                    gate.wait(5)
                reply = super().write(cell, identity)
                if not identity.startswith('0' * 32):
                    gate.set()
                return reply

        cell = 'Counter:c00000'
        ledger = driver.Ledger(self.root / 'ordered.jsonl', 'docker')
        memory = Reordered({cell: 'g0'})
        operations = driver.Operations(ledger, memory, [])
        first = operations.invoke('load-0', cell, 'load', 'write', '0' * 32 + ':1', {'index': 0})
        second = operations.invoke('load-1', cell, 'load', 'write', '1' * 32 + ':1', {'index': 1})
        worker = threading.Thread(target=operations.complete, args=(first,))
        worker.start()
        operations.complete(second)
        worker.join()
        ledger.close()
        # The earlier invocation completed last; the verifier still selects load-1's token.
        self.assertEqual(operations.latest[cell][1], 'load-1')
        self.assertEqual(operations.latest[cell][3], 'g0/' + cell + '/1')


class Provenance(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.cohort = disaster.plan(settings('10.246.0.0/20'), small())[0]
        self.spec = next(row for row in self.cohort['scenarios'] if row['publication'] == 'none')

    def run_on(self, platform, ledger_platform=None):
        record, ledger = Driver(self.cohort, self.spec).build()
        record['platform'] = platform
        ledger[0]['platform'] = ledger_platform or platform
        directory = self.root / f'{platform}-{ledger_platform}'
        write(directory, record, ledger)
        return directory

    def test_campaign_verification_refuses_development_platform_evidence(self):
        directory = self.run_on('native-development')
        with self.assertRaisesRegex(ValueError, 'never campaign evidence'):
            disaster.verify_scenario(directory, self.cohort, self.spec, EXECUTABLE)
        report = disaster.measure_development(directory, self.cohort, self.spec, EXECUTABLE)
        self.assertTrue(report['development_only'])
        self.assertEqual(report['platform'], 'native-development')
        self.assertEqual(report['metrics']['restored_cells'], self.cohort['cells'])

    def test_a_ledger_must_declare_the_platform_of_its_evidence(self):
        with self.assertRaisesRegex(ValueError, 'ledger platform differs'):
            disaster.verify_scenario(self.run_on('docker', 'native-development'), self.cohort, self.spec, EXECUTABLE)
        with self.assertRaisesRegex(ValueError, 'not a development platform'):
            disaster.measure_development(self.run_on('docker'), self.cohort, self.spec, EXECUTABLE)


class Campaign(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.catalog = self.root / 'profiles.json'
        self.catalog.write_text(json.dumps({'format': 1, 'profiles': [small()]}))
        self.settings = paired_config(settings('10.246.0.0/20', self.catalog))

    def checked(self):
        profile = small()
        return {'profile': profile, 'cohorts': disaster.plan(self.settings, profile),
                'build': {'binary_sha256': EXECUTABLE}, 'vm': {'os': 'linux', 'cpus': 8, 'memory': 21 * 2**30},
                'replacement': replacement_preflight(self.settings),
                'source_manifest': {'Cargo.toml': '0' * 64}, 'profiles_sha256': self.settings['profiles_sha256']}

    def drivers(self, fail=None, platform='docker'):
        def make(name):
            def run(context):
                if name == fail:
                    (context.directory / 'evidence.json').write_text('{"partial": true}\n')
                    raise RuntimeError('deployment refused')
                record, ledger = Driver(context.cohort, context.scenario, docker_ids=True).build()
                context.directory.rmdir()
                write(context.directory, record, ledger)
                if context.scenario['namespace'] == 'managed':
                    write_placement(context.directory, self.settings, context.scenario, record)
            run.platform = platform
            return run
        return {spec['name']: make(spec['name']) for spec in disaster.SCENARIOS}

    def run_campaign(self, drivers):
        output = self.root / RUN
        output.mkdir()
        checked = self.checked()
        record = {'format': 1, 'settings': self.settings, 'profile': disaster.PROFILE, 'preflight': checked,
                  'completed': False, 'cohorts': []}
        with patch.dict(disaster.DRIVERS, drivers, clear=True), \
                patch.object(campaign, 'source_manifest', return_value=checked['source_manifest']), \
                patch.object(campaign, 'committed_manifest', return_value=checked['source_manifest']):
            return output, disaster.run(self.settings, checked, output, record)

    def test_every_scenario_runs_in_its_own_directory_and_the_run_verifies(self):
        output, result = self.run_campaign(self.drivers())
        self.assertTrue(result['verified'])
        self.assertEqual(len(result['cohorts']), 2)
        record = json.loads((output / 'campaign.json').read_text())
        self.assertTrue(record['completed'])
        self.assertEqual({name for row in record['cohorts'] for name in row['scenarios']},
                         {spec['name'] for spec in disaster.SCENARIOS})
        receipt = json.loads((output / 'receipt.json').read_text())
        self.assertEqual(receipt['artifacts'], campaign.artifacts(output))

    def test_a_failed_scenario_keeps_its_cohort_and_leaves_the_run_incomplete(self):
        with self.assertRaisesRegex(RuntimeError, 'deployment refused'):
            self.run_campaign(self.drivers(fail='unmanaged-unpublished'))
        output = self.root / RUN
        record = json.loads((output / 'campaign.json').read_text())
        self.assertFalse(record['completed'])
        self.assertEqual(record['failure_type'], 'RuntimeError')
        self.assertEqual(len(record['cohorts']), 1)
        self.assertEqual(record['cohorts'][0]['scenarios']['unmanaged-unpublished'], 'started')
        self.assertFalse(record['cohorts'][0]['completed'])
        self.assertTrue((output / 'cohort-000/scenario-unmanaged-unpublished/evidence.json').is_file())
        self.assertTrue((output / 'receipt.json').is_file())
        with self.assertRaisesRegex(ValueError, 'unfinished or different campaign'):
            disaster.verify(output)

    def test_preflight_checks_the_engine_and_cell_group_image_before_any_resource(self):
        calls = []

        class Engine:
            def __init__(self, context, identity):
                self.context, self.identity = context, identity

            def bind(self):
                calls.append((self.identity, 'bind'))

            def invoke(self, *args):
                calls.append((self.identity, *args))
                if args[0] == 'info':
                    return json.dumps({'os': 'linux', 'cpus': 8, 'memory': 21 * 2**30,
                                       'memory_limit': True, 'cpu_quota': True})
                if args[0] in ('ps', 'network'):
                    return ''
                raise AssertionError('preflight created or inspected an unexpected resource')

        build = {'image_id': 'sha256:' + 'c' * 64, 'binary_sha256': EXECUTABLE,
                 'source_manifest_sha256': 'd' * 64, 'build_profile': 'lab'}
        with patch.dict(disaster.DRIVERS, self.drivers(), clear=True), \
                patch.object(managed_docker, 'Engine', Engine), \
                patch.object(campaign, 'image_build', return_value=build) as image, \
                patch.object(campaign, 'source_manifest', return_value={'a': 'b'}):
            checked = disaster.preflight(self.settings, small(),
                                          Engine(self.settings['context'], self.settings['engine_id']))
        self.assertEqual([(call.args[1].identity, call.args[2]) for call in image.call_args_list],
                         [('engine-source', 'cellule-perf-cell-group'), ('engine-target', 'cellule-perf-cell-group')])
        self.assertEqual(checked['build'], build)
        self.assertEqual(checked['vm']['cpus'], 8)
        self.assertEqual(checked['cohorts'], disaster.plan(self.settings, small()))
        self.assertIn(('engine-source', 'ps', '-q', '--filter', 'label=' + disaster.DRIVER_LABEL), calls)
        self.assertIn(('engine-target', 'ps', '-q', '--filter', 'label=' + disaster.DRIVER_LABEL), calls)

    def test_preflight_refuses_drifted_replacement_build(self):
        source, target = Mock(), Mock()
        target.context = self.settings['disaster_replacement']['context']
        target.identity = self.settings['disaster_replacement']['engine_id']
        engine_vm = {'os': 'linux', 'cpus': 8, 'memory': 21 * 2**30}
        with patch.dict(disaster.DRIVERS, self.drivers(), clear=True), \
                patch.object(managed_docker, 'replacement_engine', return_value=target), \
                patch.object(campaign, 'engine_info', return_value=engine_vm), \
                patch.object(campaign, 'image_build', side_effect=(
                    {'binary_sha256': 'a' * 64}, {'binary_sha256': 'b' * 64})), \
                self.assertRaisesRegex(ValueError, 'image differs'):
            disaster.preflight(self.settings, small(), source)

    def test_preflight_refuses_drivers_that_do_not_deploy_on_docker(self):
        engine = Mock()
        with patch.dict(disaster.DRIVERS, self.drivers(platform='native-development'), clear=True), \
                self.assertRaisesRegex(ValueError, 'Docker platform'):
            disaster.preflight(self.settings, small(), engine)
        self.assertEqual(engine.mock_calls, [])

    def test_preflight_refuses_an_active_driver_run(self):
        class Engine:
            def bind(self):
                pass

            def invoke(self, *args):
                if args[0] == 'info':
                    return json.dumps({'os': 'linux', 'cpus': 8, 'memory': 21 * 2**30,
                                       'memory_limit': True, 'cpu_quota': True})
                return 'abc' if args[-1] == 'label=' + disaster.DRIVER_LABEL else ''

        with patch.dict(disaster.DRIVERS, self.drivers(), clear=True), \
                self.assertRaisesRegex(ValueError, 'another workload is active'):
            disaster.preflight(self.settings, small(), Engine())


if __name__ == '__main__':
    unittest.main()
