# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from raft_fleet import save_new, validate_policy
from raft_fleet_storage import MIB, Storage, loop_binding, validate_storage


def policy():
    return {'owner': 'bounded-test', 'nodes': 5, 'cells': 4, 'cells_per_group': 2, 'group_capacity': 4,
            'image_bytes': 4 * MIB, 'extent_bytes': 1024 * MIB,
            'replay_extent_bytes': 128 * MIB, 'durable_bytes': 2752 * MIB,
            'storage': {'metadata_bytes': 128 * MIB, 'raft_bytes': 512 * MIB,
                        'images_bytes': 2048 * MIB, 'replay_bytes': 384 * MIB,
                        'object_store_bytes': 4096 * MIB, 'snapshot_scratch_bytes': 128 * MIB,
                        'extent_cache_bytes': 64 * MIB},
            'resources': {'durable_overhead_bytes': 2176 * MIB,
                          'placement': {'revision': 1, 'distinct_zones': False,
                                        'distinct_regions': False, 'max_work': 1_000_000},
                          'resident': {'durable_bytes': 64 * MIB},
                          'peak': {'durable_bytes': 64 * MIB}}}


class BoundedStorageTests(unittest.TestCase):
    def test_repair_placement_is_explicit_before_allocating_storage(self):
        for change in (lambda p: p['resources'].pop('placement'),
                       lambda p: p['resources']['placement'].update(revision=0),
                       lambda p: p['resources']['placement'].update(distinct_regions=1),
                       lambda p: p['resources']['placement'].update(max_work=0)):
            with self.subTest(change=change):
                value = policy()
                change(value)
                with self.assertRaisesRegex(ValueError, 'explicit repair placement'):
                    validate_storage(value)

    def test_shared_host_backing_requires_exact_guest_identity_before_allocation(self):
        for matched in (False, True):
            with self.subTest(matched=matched), tempfile.TemporaryDirectory() as folder:
                root = Path(folder)
                backing = root / 'shared'
                backing.mkdir()
                storage = object.__new__(Storage)
                storage.host_backing = backing
                storage.backing_disk = root / 'vm'
                storage.node_backing_disk = None
                storage.prefix = 'cellule-fleet-' + '1' * 24
                storage.root, storage.save = root, save_new
                storage.total = 19 * 1024 ** 3
                storage.check_host_space = Mock(return_value=30 * 1024 ** 3)
                storage.docker = Mock(side_effect=[json.dumps({'ID': 'engine'}), ''])

                def guest(*args):
                    if args[0] == 'sudo':
                        return 'engine'
                    if args[0] == 'cat':
                        return Path(args[1]).read_text().strip() if matched else '{}'
                    return 'virtiofs'

                storage.guest = guest
                if matched:
                    storage.prepare()
                    self.assertEqual(storage.directory, str(backing / storage.prefix))
                    with self.assertRaises(FileExistsError):
                        # Reusing the owner cannot reopen or reformat its files.
                        storage.docker.side_effect = [json.dumps({'ID': 'engine'}), '']
                        storage.prepare()
                else:
                    with self.assertRaisesRegex(ValueError, 'same directory'):
                        storage.prepare()
                    self.assertFalse((root / 'storage-intent.json').exists())
                self.assertTrue((backing / storage.prefix / 'owner.json').exists())
                self.assertTrue(all(call.args[0] in ('info', 'volume')
                                    and 'create' not in call.args for call in storage.docker.call_args_list))

    def test_insufficient_host_backing_refuses_before_any_engine_mutation(self):
        with tempfile.TemporaryDirectory() as folder:
            home = Path(folder)
            disk = home / '.colima/_lima/_disks/colima-cellule-raft-perf/datadisk'
            disk.parent.mkdir(parents=True)
            disk.touch()
            docker = Mock()
            with patch('raft_fleet_storage.Path.home', return_value=home), \
                 patch('raft_fleet_storage.os.statvfs', return_value=Mock(f_bavail=1, f_frsize=4096)):
                with self.assertRaisesRegex(ValueError, 'physical VM backing'):
                    Storage(docker, save_new, home, 'cellule-fleet-' + '1' * 24,
                            'io.cellule.fleet.lab=' + '1' * 24, 'image', policy(), disk)
            docker.assert_not_called()

    def test_capacity_accounts_for_all_shared_pools_and_filesystem_overhead(self):
        value = policy()
        validate_policy(value)
        self.assertEqual(validate_storage(value), 19456 * MIB)
        for mutate in (
            lambda p: p['resources'].update(durable_overhead_bytes=2175 * MIB),
            lambda p: p.update(durable_bytes=3072 * MIB),
            lambda p: p.update(extent_bytes=512 * MIB),
            lambda p: p.update(extent_bytes=2048 * MIB),
            lambda p: p.update(replay_extent_bytes=384 * MIB),
            lambda p: p['storage'].update(snapshot_scratch_bytes=512 * MIB),
        ):
            changed = copy.deepcopy(value)
            mutate(changed)
            with self.assertRaises(ValueError):
                validate_policy(changed)

    def test_vm_root_backing_verifies_two_guest_devices_before_creating_owner(self):
        for distinct in (True, False):
            with self.subTest(distinct=distinct):
                storage = object.__new__(Storage)
                storage.directory = '/docker/backing'
                storage.node_backing_disk = Path('/host/root-disk')
                storage.prefix = 'cellule-fleet-' + '1' * 24
                storage.total = validate_storage(policy())
                storage.store_bytes = policy()['storage']['object_store_bytes']

                def guest(*args):
                    if args[1] == 'findmnt':
                        if args[3] == storage.directory and distinct:
                            return '/dev/vdb1[/docker] ext4'
                        return '/dev/vda1 ext4'
                    if args[1] == 'df':
                        return 'Avail\n' + str(storage.total * 2)
                    return ''

                storage.guest = Mock(side_effect=guest)
                if distinct:
                    audit = storage.prepare_vm_root()
                    self.assertEqual(audit['node_backing_device'], '/dev/vda1')
                    self.assertEqual(audit['store_backing_device'], '/dev/vdb1')
                    storage.guest.assert_called_with('sudo', 'mkdir', '-m', '0700', storage.node_directory)
                else:
                    with self.assertRaisesRegex(ValueError, 'separate from RustFS'):
                        storage.prepare_vm_root()
                    self.assertFalse(any(call.args[1:4] == ('mkdir', '-m', '0700')
                                         for call in storage.guest.call_args_list))

    def test_split_backing_keeps_store_on_its_original_disk(self):
        with tempfile.TemporaryDirectory() as folder:
            storage = object.__new__(Storage)
            storage.root, storage.save = Path(folder), save_new
            storage.directory, storage.node_directory = '/store', '/root-disk'
            storage.prefix = 'cellule-fleet-' + '1' * 24
            storage.volumes = {}
            storage.guest = Mock(side_effect=OSError('stop before any disk allocation'))
            for name, directory in (('node1-raft', '/root-disk'), ('store', '/store')):
                with self.assertRaises(OSError):
                    storage.create(name, 64 * MIB)
                self.assertIn(f'of={directory}/{name}.img', storage.guest.call_args.args)

    def test_vm_root_mode_refuses_disk_images_on_same_host_filesystem(self):
        with tempfile.TemporaryDirectory() as folder:
            home = Path(folder)
            lima = home / '.colima/_lima'
            data = lima / '_disks/colima-cellule-raft-perf/datadisk'
            root = lima / 'colima-cellule-raft-perf/disk'
            for disk in (data, root):
                disk.parent.mkdir(parents=True)
                disk.touch()
            docker = Mock()
            with patch('raft_fleet_storage.Path.home', return_value=home):
                with self.assertRaisesRegex(ValueError, 'different host filesystems'):
                    Storage(docker, save_new, home, 'cellule-fleet-' + '1' * 24,
                            'io.cellule.fleet.lab=' + '1' * 24, 'image', policy(), data, nodes_on_vm_root=True)
            docker.assert_not_called()

    def test_only_exact_loop_backing_can_be_formatted(self):
        row = {'loopdevices': [{'name': '/dev/loop10', 'back-file': '/owned/node1.img'}]}
        loop_binding(row, '/dev/loop10', '/owned/node1.img')
        for device, backing in [('/dev/vdb', '/owned/node1.img'),
                                ('/dev/loop11', '/owned/node1.img'),
                                ('/dev/loop10', '/another/node1.img')]:
            with self.assertRaises(ValueError):
                loop_binding(row, device, backing)

    def test_sixth_node_uses_only_its_owned_fields(self):
        storage = object.__new__(Storage)
        storage.policy = {**policy(), 'nodes': 6}
        storage.create = Mock(side_effect=lambda name, size: name)
        storage.volumes = {f'node6-{role}': {'available_bytes': 1024 * MIB}
                           for role in ('metadata', 'raft', 'images', 'replay')}
        mounts = storage.node_mounts(6)
        self.assertEqual([call.args[0] for call in storage.create.call_args_list],
                         ['node6-metadata', 'node6-raft', 'node6-images', 'node6-replay'])
        self.assertEqual(mounts[:2], ['-v', 'node6-metadata:/data'])
        with self.assertRaisesRegex(ValueError, 'outside the storage policy'):
            storage.node_mounts(7)

    def test_lost_format_reply_never_reformats_on_retry(self):
        with tempfile.TemporaryDirectory() as folder:
            storage = object.__new__(Storage)
            storage.root = Path(folder)
            storage.save = save_new
            storage.directory = '/owned'
            storage.node_directory = None
            storage.prefix = 'cellule-fleet-' + '1' * 24
            storage.volumes = {}
            storage.check_host_space = Mock()
            calls = []

            def guest(*args, timeout=300):
                calls.append((args, timeout))
                if 'mkfs.ext4' in args:
                    raise TimeoutError('unknown format outcome')
                if '--find' in args:
                    return '/dev/loop10'
                if '--json' in args:
                    return json.dumps({'loopdevices': [{'name': '/dev/loop10',
                                                       'back-file': '/owned/node6-images.img'}]})
                return ''

            storage.guest = guest
            with self.assertRaises(TimeoutError):
                storage.create('node6-images', 4608 * MIB)
            before = list(calls)
            with self.assertRaises(FileExistsError):
                storage.create('node6-images', 4608 * MIB)
            self.assertEqual(calls, before)
            self.assertEqual(calls[0][1], 1212)
            self.assertTrue((storage.root / 'storage-node6-images-format-intent.json').exists())

    def test_guest_preserves_argument_boundaries_without_shell(self):
        with patch('raft_fleet_storage.subprocess.run', return_value=Mock(returncode=0, stdout='ok\n')) as run:
            self.assertEqual(Storage.guest(None, 'printf', '%s', 'a b $x'), 'ok')
        self.assertEqual(run.call_args.args[0][-3:], ['printf', '%s', 'a b $x'])


if __name__ == '__main__':
    unittest.main()
