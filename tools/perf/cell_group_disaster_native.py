#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Development platform for the CG-13 drivers: native processes on loopback.

Voters and operators run the locally built cellule-perf-cell-group, against the
native `rustfs` server. This checks the scenario flow and the evidence shape
only. It measures sampled process RSS, not cgroup peaks, and erases
directories rather than containers, so its output is never campaign evidence.
"""
import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import subprocess
import sys
import time
from types import SimpleNamespace

import cell_group_disaster as disaster
import cell_group_disaster_unmanaged as unmanaged
from raft_run import read_json, require
from run import create_bucket

ROOT = Path(__file__).resolve().parents[2]
DECLARED_LIMIT = 3 * 1024**3  # Development budget, not an enforced cgroup limit.


class NativePlatform:
    # Development only: refused by campaign preflight and verify_scenario.
    name = 'native-development'

    def __init__(self, root, binary, rustfs='rustfs', store_port=19300, checkpoint_entries=4):
        # Development loads are small, so groups checkpoint more often.
        self.checkpoint_entries = checkpoint_entries
        self.root, self.binary, self.rustfs = Path(root), Path(binary), rustfs
        self.endpoint = f'http://127.0.0.1:{store_port}'
        self.store_port = store_port
        self.processes, self.volumes, self.peaks, self.store = {}, set(), {}, None
        self.secrets = []
        (self.root / 'volumes').mkdir(parents=True, exist_ok=True)

    # -- addressing ------------------------------------------------------
    def host(self, generation, slot):
        return '127.0.0.1'

    def url(self, slot):
        return f'http://127.0.0.1:{8080 + slot}'

    # -- storage ---------------------------------------------------------
    def start_store(self, config):
        self.secrets = [config[key] for key in ('access', 'secret', 'token') if key in config]
        data = self.root / 'rustfs'
        data.mkdir()
        env = {**os.environ, 'RUSTFS_ACCESS_KEY': config['access'], 'RUSTFS_SECRET_KEY': config['secret']}
        log = open(self.root / 'rustfs.log', 'w')
        self.store = subprocess.Popen([self.rustfs, 'server', '--address', f'127.0.0.1:{self.store_port}', str(data)],
                                      env=env, stdout=log, stderr=subprocess.STDOUT)
        unmanaged.wait(lambda: create_bucket(self.endpoint, config['bucket'], config['access'], config['secret']) == 200,
                       90, 'native RustFS bucket')

    def volume(self, name):
        path = self.root / 'volumes' / name
        path.mkdir()
        self.volumes.add(name)
        return name

    # -- processes -------------------------------------------------------
    def stage(self, name, config, step):
        directory = self.root / 'config' / name
        directory.mkdir(parents=True, exist_ok=True)
        (directory / 'config.json').write_text(json.dumps(config))
        (directory / 'step.json').write_text(json.dumps(step))
        return directory

    def spawn(self, name, action, volume, config, step):
        directory = self.stage(name, config, step)
        env = {**os.environ, 'CELLULE_GROUP_ACTION': action, 'CELLULE_GROUP_CONFIG': str(directory / 'config.json'),
               'CELLULE_CG13_STEP': str(directory / 'step.json'),
               'CELLULE_GROUP_DATA': str(self.root / 'volumes' / volume)}
        log = open(self.root / f'{name}.log', 'a')
        return subprocess.Popen([str(self.binary)], env=env, stdout=log, stderr=subprocess.STDOUT)

    def launch(self, name, volume, config, step):
        container = hashlib.sha256((name + secrets.token_hex(8)).encode()).hexdigest()
        self.processes[container] = {'name': name, 'volume': volume, 'process': None, 'exit': None}
        self.start(container, config, step)
        return container

    def start(self, container, config, step):
        row = self.processes[container]
        require(row['volume'] in self.volumes, 'fenced native disk cannot restart')
        require(row['process'] is None or row['process'].poll() is not None, 'native voter already running')
        row['process'] = self.spawn(row['name'], 'cg13-node', row['volume'], config, step)

    def sample(self, container):
        process = self.processes[container]['process']
        if process is not None and process.poll() is None:
            result = subprocess.run(['ps', '-o', 'rss=', '-p', str(process.pid)], capture_output=True, text=True)
            if result.returncode == 0 and result.stdout.strip():
                self.peaks[container] = max(self.peaks.get(container, 0), int(result.stdout) * 1024)

    def stop(self, container, timeout=60):
        self.sample(container)
        process = self.processes[container]['process']
        if process is None or process.poll() is not None:
            return process.returncode if process else None
        process.send_signal(signal.SIGTERM)
        try:
            return process.wait(timeout)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(10)
            return None

    def operator(self, config, step, volume=None):
        name = f"operator-{secrets.token_hex(4)}"
        if volume is None:
            volume = self.volume(name)
        process = self.spawn(name, 'cg13-operator', volume, config, step)
        code = process.wait(600)
        text = (self.root / f'{name}.log').read_text()
        require(code == 0, f"native operator {step['input'].get('step')} failed: {text[-600:]}")
        return json.loads(text.strip().splitlines()[-1])

    def memory(self, container):
        self.sample(container)
        require(container in self.peaks, 'no native RSS sample')
        return {'memory_peak': self.peaks[container], 'memory_max': DECLARED_LIMIT}

    def fence(self, owner, inventory):
        proofs = []
        for container, volume in inventory:
            self.stop(container, timeout=5)
            shutil.rmtree(self.root / 'volumes' / volume)
            self.volumes.discard(volume)
            self.processes.pop(container)
            proofs.append({'container_id': container, 'volume': volume,
                           'container_absent': container not in self.processes,
                           'disk_absent': not (self.root / 'volumes' / volume).exists()})
        return proofs

    def restart_probe(self, container):
        return container in self.processes

    def joined_stop(self, container):
        code = self.stop(container)
        return {'joined': code is not None, 'exit_code': -1 if code is None else code, 'oom_killed': False}

    # -- managed roles ---------------------------------------------------
    def redact(self, text):
        for secret in self.secrets:
            text = text.replace(secret, '[REDACTED]')
        return text

    def physical_host(self, generation):
        """A declared host per generation, as the managed fixture simulates nodes.

        Development only: a real deployment derives the host from its Docker
        daemon, and the SDK still refuses a replacement on a fenced host.
        """
        return hashlib.sha256(f'native-development-host/{generation}'.encode()).hexdigest()[:32]

    def managed_address(self, generation, slot):
        # Each generation binds its own ports, so a replacement never races a
        # fenced voter's sockets.
        base, api = 17000 + 100 * generation + 10 * slot, 28080 + 10 * generation + slot
        return {'host': '127.0.0.1', 'peer_ports': [base, base + 1, base + 2], 'api_port': api,
                'endpoint': f'http://127.0.0.1:{api}'}

    def tls_paths(self, row):
        fixtures = ROOT / 'crates/cellule/transport/tcp/fixtures'
        return {name: str(fixtures / file) for name, file in
                (('ca', 'ca.der'), ('certificate', 'server.der'), ('key', 'key.der'))}

    def spawn_managed(self, name, action, volume, config):
        directory = self.root / 'config' / name
        directory.mkdir(parents=True, exist_ok=True)
        (directory / 'config.json').write_text(json.dumps(config))
        env = {**os.environ, 'CELLULE_GROUP_ACTION': action, 'CELLULE_GROUP_CONFIG': str(directory / 'config.json'),
               'CELLULE_GROUP_DATA': str(self.root / 'volumes' / volume)}
        log = open(self.root / f'{name}.log', 'a')
        return subprocess.Popen([str(self.binary)], env=env, stdout=log, stderr=subprocess.STDOUT)

    def launch_managed(self, name, volume, config, row):
        container = hashlib.sha256((name + secrets.token_hex(8)).encode()).hexdigest()
        self.processes[container] = {'name': name, 'volume': volume, 'process': None, 'exit': None}
        self.start_managed(container, config)
        return container

    def start_managed(self, container, config):
        row = self.processes[container]
        require(row['volume'] in self.volumes, 'fenced native disk cannot restart')
        require(row['process'] is None or row['process'].poll() is not None, 'native voter already running')
        row['process'] = self.spawn_managed(row['name'], 'managed-node', row['volume'], config)

    def managed_volume(self, generation, name):
        return self.volume(name)

    def confirm_store(self, source, replacement):
        # Both declared development hosts share the native RustFS service.
        pass

    def managed_operator(self, mode, body, generation=0):
        name = f'{mode}-{secrets.token_hex(4)}'
        process = self.spawn_managed(name, mode, self.volume(name), body)
        process.wait(600)
        lines = [line for line in (self.root / f'{name}.log').read_text().splitlines()
                 if line.startswith('{') and '"managed_recovery"' in line]
        require(lines, f'native {mode} printed no reply (exit {process.returncode})')
        return json.loads(lines[-1])

    def attestation(self, row, observed, directory):
        """Declared budgets with sampled usage; referenced as fixture-only evidence."""
        container = row['container']
        self.sample(container)
        used = sum(path.stat().st_size for path in (self.root / 'volumes' / row['volume']).rglob('*')
                   if path.is_file())
        # As the managed fixture declares: the durable budget covers the profile.
        durable = max(observed['byte_capacity'], 1024**3)
        measured = {'container_id': container, 'declared': {'cpu_millis': 1000, 'memory_bytes': DECLARED_LIMIT,
                                                            'durable_bytes': durable},
                    'memory_current': self.peaks.get(container, 0), 'durable_bytes_used': used,
                    'profile_digest': observed['profile_digest'], 'boot': observed['boot'],
                    'development_only': True}
        text = json.dumps(measured, sort_keys=True).encode()
        digest = hashlib.sha256(text).hexdigest()
        (Path(directory) / f'capacity-{digest}.json').write_bytes(text)
        return {'boot': observed['boot'], 'profile_revision': 1,
                'profile_digest': list(bytes.fromhex(observed['profile_digest'])), 'cpu_millis': 1000,
                'memory_bytes': DECLARED_LIMIT, 'durable_bytes': durable,
                'engine_slots': observed['group_capacity'], 'memory_swap_disabled': True,
                'used_memory_bytes': measured['memory_current'], 'used_durable_bytes': used,
                'evidence_digest': list(bytes.fromhex(digest)),
                'evidence_reference': 'fixture-only/native-development-attestation'}

    def docker(self, *args):
        """Answer the launcher's absence reads from this platform's registry."""
        if args[:3] == ('ps', '-aq', '--no-trunc'):
            return '\n'.join(self.processes)
        if args[:2] == ('volume', 'ls'):
            return '\n'.join(sorted(self.volumes))
        raise ValueError('unsupported native platform read')

    def close(self, directory):
        for container in list(self.processes):
            self.stop(container, timeout=10)
        if self.store is not None:
            self.store.terminate()
            self.store.wait(30)


def development_cohort(scenario, cells, occupancy, seconds, rate, mode):
    catalog = read_json(ROOT / 'tools/multi-raft/release/profiles.json')
    profile = copy.deepcopy(next(row for row in catalog['profiles'] if row['id'] == disaster.PROFILE))
    profile.update(cells=cells, occupancies=[occupancy], gate_occupancies=[occupancy],
                   duration_seconds=seconds * len(disaster.SCENARIOS), offered_requests_per_second=rate,
                   repetitions=1, image_modes=[mode])
    settings = {'run_id': secrets.token_hex(8), 'network_cidr': '10.250.0.0/18', 'workload': {'seed': 7}}
    cohort = disaster.plan(settings, profile)[0]
    return cohort, next(spec for spec in cohort['scenarios'] if spec['name'] == scenario)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, default=ROOT / 'target/debug/cellule-perf-cell-group')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--scenario', default='unmanaged-reclaimed')
    parser.add_argument('--mode', choices=['materialized', 'extents'], default='materialized')
    parser.add_argument('--cells', type=int, default=32)
    parser.add_argument('--occupancy', type=int, default=8)
    parser.add_argument('--seconds', type=int, default=10)
    parser.add_argument('--rate', type=float, default=10)
    parser.add_argument('--managed-setup', action='store_true',
                        help='provision a managed deployment and its frozen layout only')
    args = parser.parse_args()
    require(not args.output.exists(), 'output must be fresh')
    cohort, spec = development_cohort(args.scenario, args.cells, args.occupancy, args.seconds, args.rate, args.mode)
    executable = hashlib.sha256(args.binary.read_bytes()).hexdigest()
    directory = args.output / f"scenario-{spec['name']}"
    directory.mkdir(parents=True, mode=0o700)
    context = SimpleNamespace(cohort=cohort, scenario=spec, directory=directory, settings={},
                              preflight={'build': {'binary_sha256': executable}})
    platform = NativePlatform(args.output / 'native', args.binary)
    started = time.monotonic()
    if args.managed_setup:
        import cell_group_disaster_managed as managed
        scenario = managed.ManagedScenario(context, platform)
        try:
            scenario.setup()
            print(json.dumps({'seconds': round(time.monotonic() - started, 1), 'development_only': True,
                              'groups': [row['history'] for _, row in sorted(scenario.sources.items())]}, indent=2))
        finally:
            scenario.ledger.close()
            scenario.save()
            platform.close(directory)
        return
    if spec['namespace'] == 'managed':
        import cell_group_disaster_managed as managed
        managed.ManagedScenario(context, platform).run()
    else:
        unmanaged.Scenario(context, platform).run()
    report = disaster.measure_development(directory, cohort, spec, executable)
    report.update(seconds=round(time.monotonic() - started, 1), scenario=spec['name'],
                  note='Development platform run: never campaign or qualification evidence.')
    (args.output / 'development-report.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(report, indent=2))


if __name__ == '__main__':
    sys.exit(main())
