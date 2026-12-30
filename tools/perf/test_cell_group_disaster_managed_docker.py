# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Test the paired-engine ownership boundary without host or Docker actions."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import cell_group_disaster as disaster
from cell_group_disaster_managed_docker import LABEL, ManagedDockerPlatform, replacement_engine
from test_cell_group_disaster import paired_config, settings, small


class ManagedDocker(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.settings = paired_config(settings())
        cohort = disaster.plan(self.settings, small())[0]
        self.context = SimpleNamespace(settings=self.settings, cohort=cohort, scenario=cohort['scenarios'][0],
                                       directory=Path(directory.name))
        build = {'image_id': self.settings['image']}
        self.context.preflight = {'build': build, 'replacement': {**self.settings['disaster_replacement'],
                                                                  'build': build}}
        self.platform = ManagedDockerPlatform(self.context)
        self.platform.engine.bind, self.platform.replacement.bind = Mock(), Mock()
        self.platform.engine.invoke, self.platform.replacement.invoke = Mock(), Mock()
        self.platform.store_probe = {'observed_revision': 1}
        self.platform.voters = {f'{slot + 1:064x}': {'generation': 0, 'slot': slot, 'volume': f'old-{slot}'}
                                for slot in range(cohort['nodes'])}
        self.old = {container: row['volume'] for container, row in self.platform.voters.items()}

    def test_requires_a_distinct_explicit_engine_and_an_outside_private_upstream(self):
        self.assertNotEqual(self.platform.physical_host(0), self.platform.physical_host(1))
        for update, message in (
                ({'engine_id': self.settings['engine_id']}, 'different Docker context and Engine'),
                ({'context': self.settings['context']}, 'different Docker context and Engine'),
                ({'rustfs_host': '127.0.0.1'}, 'explicit private IPv4'),
                ({'rustfs_host': '10.246.4.7'}, 'overlaps a planned Docker subnet'),
                ({'rustfs_host': '2001:db8::1'}, 'Expected 4 octets')):
            with self.subTest(update=update), self.assertRaisesRegex(ValueError, message):
                replacement_engine({**self.settings, 'disaster_replacement': {
                    **self.settings['disaster_replacement'], **update}})

    def test_replacement_needs_full_fence_and_probes_before_it_can_create_a_voter(self):
        row = {'generation': 1, 'slot': 0, **self.platform.managed_address(1, 0)}
        generation_zero = self.platform.managed_address(0, 0)
        self.assertNotEqual(row['host'], generation_zero['host'])
        self.assertNotEqual(row['endpoint'], generation_zero['endpoint'])
        self.platform.start_managed = Mock()
        target = self.platform.replacement.invoke
        for proof, probes in (({}, set()), (self.old, set()), (self.old, set(list(self.old)[:-1]))):
            self.platform.fenced, self.platform.restart_refused = proof, probes
            with self.assertRaisesRegex(ValueError, 'exact source container and disk fence'):
                self.platform.launch_managed('new', 'new', {}, row)
            target.assert_not_called()

        self.platform.fenced, self.platform.restart_refused = self.old, set(self.old)
        container = 'f' * 64
        target.side_effect = [json.dumps([{'Name': 'new', 'Labels': {LABEL: self.platform.owner}}]), container]
        self.assertEqual(self.platform.launch_managed('new', 'new', {}, row), container)
        self.platform.start_managed.assert_called_once_with(container, {})
        create = target.call_args.args
        self.assertEqual(create[0], 'create')
        self.assertIn(row['host'], create)
        self.assertIn('127.0.0.1:' + row['endpoint'].rsplit(':', 1)[-1] + ':8080', create)
        self.platform.engine.invoke.assert_not_called()

    def test_fence_and_restart_probes_stay_on_exact_source_engine(self):
        owner = self.platform.owner
        incomplete = list(self.old.items())[:-1]
        with patch('cell_group_disaster_docker.fence_and_delete') as remove:
            with self.assertRaisesRegex(ValueError, 'every source voter and disk'):
                self.platform.fence(owner, incomplete)
            remove.assert_not_called()

            def erase(docker, run_id, inventory):
                self.assertEqual((run_id, dict(inventory)), (owner, self.old))
                docker('source-erasure')
                return [{'container_id': container, 'volume': volume, 'container_absent': True, 'disk_absent': True}
                        for container, volume in inventory]

            remove.side_effect = erase
            self.platform.fence(owner, list(self.old.items()))
        self.assertEqual(self.platform.fenced, self.old)
        self.platform.engine.invoke.assert_called_once_with('source-erasure')
        self.platform.replacement.invoke.assert_not_called()

        self.platform.engine.invoke.return_value = ''
        with patch('cell_group_disaster_docker.subprocess.run', return_value=SimpleNamespace(returncode=1)) as run:
            container = next(iter(self.old))
            self.assertFalse(self.platform.restart_probe(container))
            self.assertEqual(self.platform.restart_refused, {container})
            self.assertEqual(run.call_args.args[0], ['docker', '--context', self.platform.engine.context,
                                                    'start', container])
            self.platform.replacement.invoke.assert_not_called()


if __name__ == '__main__':
    unittest.main()
