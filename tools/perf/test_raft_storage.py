# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import unittest
from unittest.mock import Mock

import raft_storage as storage


class SplitStorage(unittest.TestCase):
    run_id = 'a' * 24
    prefix = 'cellule-mr14-' + run_id
    store = prefix + '-store'

    def test_shared_filesystem_stops_before_mkdir(self):
        docker = Mock(return_value='1\n2\n1')
        with self.assertRaisesRegex(ValueError, 'distinct'):
            storage.prepare(docker, 'image', 'owner', [self.prefix + '-node1'], self.store)
        docker.assert_called_once()
        self.assertIn('stat', docker.call_args.args)
        self.assertNotIn('mkdir', docker.call_args.args)

    def test_disposable_mount_evidence_requires_every_node_and_exact_ceiling(self):
        nodes = [self.prefix + '-node' + str(i) for i in range(1, 4)]
        docker = Mock(return_value='tmpfs 360448 4096')
        report = dict(run_id=self.run_id, storage_devices={'sql': 1, 'raft': 2, 'store': 3},
                      storage_mounts={n: storage.mounts(n) for n in nodes + [self.store]},
                      workspace_tmpfs=True, scratch_filesystems=storage.capture_scratch(docker, nodes))
        storage.verify(report, 3)
        self.assertIn(storage.SCRATCH + '/extents.lock', docker.call_args.args)
        for bad in ({}, {'type': 'ext2/ext3', 'bytes': 1408 * 1024**2}, {'type': 'tmpfs', 'bytes': 1}):
            report['scratch_filesystems'][nodes[1]] = bad
            with self.assertRaisesRegex(ValueError, 'workspace filesystems'):
                storage.verify(report, 3)
        del report['scratch_filesystems']
        with self.assertRaisesRegex(ValueError, 'workspace filesystems'):
            storage.verify(report, 3)

    def test_node_and_store_mounts(self):
        nodes = [self.prefix + '-node' + str(i) for i in range(1, 4)]
        docker = Mock(side_effect=['1\n2\n3', 'xfs\nxfs\nxfs', ''])
        devices = storage.prepare(docker, 'image', 'owner', nodes, self.store)
        self.assertIn('mkdir', docker.call_args.args)
        self.assertNotIn('-p', docker.call_args.args)
        report = dict(run_id=self.run_id, storage_devices=devices,
                      storage_mounts={name: storage.mounts(name) for name in nodes + [self.store]})
        storage.verify(report, 3)
        self.assertEqual(report['storage_mounts'][nodes[0]],
                         {'/data': '/mnt/cellule-raft/' + nodes[0],
                          '/data/node/raft-cells': '/mnt/cellule-sql/' + nodes[0]})
        report['storage_mounts'][nodes[0]] = storage.mounts(nodes[1])
        with self.assertRaisesRegex(ValueError, 'differ'):
            storage.verify(report, 3)
