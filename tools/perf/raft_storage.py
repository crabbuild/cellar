# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Optional split filesystems on the dedicated Colima guest."""
import json
import re

ROOTS = {'sql': '/mnt/cellule-sql', 'raft': '/mnt/cellule-raft', 'store': '/mnt/cellule-store'}


# The extent owner puts only private, disposable command work here. All
# committed data remains on the inspected disk mounts. The size is a ceiling,
# charged on use to the existing node memory cgroup, with no extra swap.
SCRATCH = '/data/node/raft-cells/extent-inventory/disposable'
SCRATCH_MIB = 1408


SCRATCH_OPTIONS = f'rw,nosuid,nodev,noexec,mode=0700,size={SCRATCH_MIB}m'


def scratch_arguments():
    return ['--tmpfs', f'{SCRATCH}:{SCRATCH_OPTIONS}']


def capture_scratch(docker, nodes):
    result = {}
    for node in nodes:
        # Check the lock file on the live filesystem, not just the requested
        # mount. A missing or unused scratch root is a failed experiment.
        kind, blocks, size = docker('exec', node, 'stat', '-f', '-c', '%T %b %S',
                                    SCRATCH + '/extents.lock').split()
        result[node] = {'type': kind, 'bytes': int(blocks) * int(size)}
    return result


def mounts(name):
    if not re.fullmatch(r'cellule-mr14-[a-f0-9]{24}-(?:node[1-5]|store)', name):
        raise ValueError('invalid storage owner')
    # Keep the engine's 'raft' child absent on first start. A mount at
    # that child would select Resume on a fresh volume.
    targets = {'store': '/data'} if name.endswith('-store') else {
        'raft': '/data', 'sql': '/data/node/raft-cells'}
    return {target: f'{ROOTS[role]}/{name}' for role, target in targets.items()}


def arguments(name, isolated):
    if not isolated:
        return ['-v', name + ':/data']
    return [arg for dst, src in mounts(name).items()
            for arg in ('--mount', f'type=bind,src={src},dst={dst}')]


def check_devices(devices):
    if (set(devices) != set(ROOTS) or any(type(n) is not int or n <= 0 for n in devices.values())
            or len(set(devices.values())) != len(ROOTS)):
        raise ValueError('Raft, SQLite and RustFS require distinct filesystem devices')


def prepare(docker, image, owner, nodes, store):
    # Docker --mount refuses missing roots. Never create or format a device.
    def helper(*args, readonly=False):
        roots = [arg for role, path in ROOTS.items()
                 for arg in ('--mount', f'type=bind,src={path},dst=/{role}' + (',readonly' if readonly else ''))]
        return docker('run', '--rm', '--network', 'none', '--label', owner,
                      *roots, '--entrypoint', args[0], image, *args[1:])
    values = helper('stat', '-c', '%d', *('/' + role for role in ROOTS), readonly=True)
    devices = dict(zip(ROOTS, map(int, values.splitlines()), strict=True))
    check_devices(devices)
    kinds = helper('stat', '-f', '-c', '%T', *('/' + role for role in ROOTS), readonly=True)
    if len(kinds.splitlines()) != len(ROOTS) or not set(kinds.splitlines()) <= {'ext2/ext3', 'xfs', 'btrfs'}:
        raise ValueError('expected dedicated ext4, XFS or Btrfs guest filesystems')
    for name in [*nodes, store]:
        mounts(name)
    # Exclusive mkdir also rejects retained directories and symlinks.
    helper('mkdir', '-m', '700', *(f'/{role}/{name}' for name in nodes for role in ('sql', 'raft')),
           '/store/' + store)
    return devices


def capture(docker, names):
    result = {}
    for name in names:
        rows = json.loads(docker('inspect', '--format', '{{json .Mounts}}', name))
        result[name] = {m['Destination']: m['Source'] for m in rows
                        if m['Destination'].startswith('/data') and m['Type'] == 'bind' and m['RW'] is True}
    return result


def verify(report, nodes):
    if 'workspace_tmpfs' in report or 'scratch_filesystems' in report:
        prefix = 'cellule-mr14-' + report['run_id']
        expected = {f'{prefix}-node{i+1}': {'type': 'tmpfs', 'bytes': SCRATCH_MIB * 1024**2}
                    for i in range(nodes)}
        if (report.get('workspace_tmpfs') is not True or 'storage_devices' not in report
                or report.get('scratch_filesystems') != expected):
            raise ValueError('disposable workspace filesystems differ from plan')
    if 'storage_devices' not in report and 'storage_mounts' not in report:
        return
    check_devices(report['storage_devices'])
    prefix = 'cellule-mr14-' + report['run_id']
    names = [f'{prefix}-node{i+1}' for i in range(nodes)] + [prefix + '-store']
    if report['storage_mounts'] != {name: mounts(name) for name in names}:
        raise ValueError('split storage mounts differ from plan')
