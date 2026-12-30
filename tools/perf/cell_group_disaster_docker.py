# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Docker platform for the CG-13 drivers: one owned network, RustFS and voters.

Every container, volume and network carries the scenario owner's label. Voters
get one CPU and 3 GiB without extra swap; their configuration reaches each
stopped container through the Docker API with exact byte readback. Old voters
are erased with `group_fence.fence_and_delete`; their absence is confirmed by
positive Docker reads before any certificate is signed.
"""
import ipaddress
import json
from pathlib import Path
import subprocess
import sys

from cell_group_resources import Engine
from raft_run import RUSTFS, require
from run import create_bucket

ROOT = Path(__file__).resolve().parents[2]
# Appended, so tools/perf modules keep precedence over same-named multi-raft ones.
sys.path.append(str(ROOT / 'tools/multi-raft'))
from group_configuration import copy_configuration  # noqa: E402
from group_fence import fence_and_delete  # noqa: E402

LABEL = 'io.cellule.dr.run'
VOTER = ('--cpus', '1', '--memory', '3g', '--memory-swap', '3g')
OPERATOR = ('--cpus', '1', '--memory', '2g', '--memory-swap', '2g')
STORE = ('--cpus', '2', '--memory', '4g', '--memory-swap', '4g')
FILES = ('config.json', 'step.json')


class DockerPlatform:
    # The only platform whose runs can qualify (cell_group_disaster.PLATFORM).
    name = 'docker'

    def __init__(self, context):
        settings = context.settings
        self.engine = Engine(settings['context'], settings['engine_id'])
        self.image, self.port_base = settings['image'], settings['port_base']
        self.owner = context.scenario['owner']
        self.label = f'{LABEL}={self.owner}'
        self.network = f'cellule-cg13-{self.owner}'
        self.subnet = ipaddress.ip_network(context.scenario['subnet'])
        self.private = Path(context.directory) / 'config'
        self.directory = Path(context.directory)
        self.endpoint = 'http://rustfs:9000'
        self.peaks, self.names, self.secrets = {}, {}, []

    def docker(self, *args):
        return self.engine.invoke(*args)

    # -- addressing ------------------------------------------------------
    def host(self, generation, slot):
        return str(self.subnet[11 + 10 * generation + slot])

    def url(self, slot):
        return f'http://127.0.0.1:{self.port_base + 1 + slot}'

    # -- storage ---------------------------------------------------------
    def start_store(self, config):
        self.secrets = [config['access'], config['secret'], config['token']]
        self.docker('network', 'create', '--label', self.label, '--subnet', str(self.subnet), self.network)
        network = json.loads(self.docker('network', 'inspect', self.network))[0]
        require(network['Labels'].get(LABEL) == self.owner
                and network['IPAM']['Config'][0]['Subnet'] == str(self.subnet),
                'owned network differs from the planned subnet')
        volume = self.volume(f'cellule-cg13-{self.owner}-objects')
        # RustFS runs as UID 10001; prepare its one volume without credentials.
        self.docker('run', '--rm', '--network', 'none', '--label', self.label, '--entrypoint', 'chown',
                    '-v', volume + ':/data', self.image, '10001:10001', '/data')
        self.docker('run', '-d', '--label', self.label, '--name', f'cellule-cg13-{self.owner}-rustfs',
                    '--network', self.network, '--network-alias', 'rustfs', *STORE,
                    '-p', f'127.0.0.1:{self.port_base}:9000', '-v', volume + ':/data',
                    '-e', 'RUSTFS_ACCESS_KEY=' + config['access'], '-e', 'RUSTFS_SECRET_KEY=' + config['secret'],
                    '-e', 'RUSTFS_CONSOLE_ENABLE=false', RUSTFS, '/data')
        from cell_group_disaster_unmanaged import wait
        wait(lambda: create_bucket(f'http://127.0.0.1:{self.port_base}', config['bucket'], config['access'],
                                   config['secret']) == 200, 90, 'RustFS bucket')

    def volume(self, name):
        self.docker('volume', 'create', '--label', self.label, name)
        return name

    # -- containers ------------------------------------------------------
    def stage(self, container, config, step):
        self.private.mkdir(mode=0o700, exist_ok=True)
        (self.private / 'config.json').write_text(json.dumps(config))
        (self.private / 'step.json').write_text(json.dumps(step))
        state = self.inspect(container)
        require(not state['State']['Running'], 'configuration cannot change under a live process')
        copy_configuration(self.engine.context, container, self.private, FILES)

    def inspect(self, container):
        value = json.loads(self.docker('inspect', container))[0]
        require(value['Config']['Labels'].get(LABEL) == self.owner, 'container owner changed')
        return value

    def launch(self, name, volume, config, step):
        slot = step['slot']
        container = self.docker('create', '--label', self.label, '--restart=no', '--name', name,
                                '--network', self.network, '--ip', self.host(step['generation'], slot), *VOTER,
                                '-p', f'127.0.0.1:{self.port_base + 1 + slot}:{8080 + slot}',
                                '-v', volume + ':/data', '-e', 'CELLULE_GROUP_ACTION=cg13-node', self.image)
        self.names[container] = name
        self.stage(container, config, step)
        self.docker('start', container)
        return container

    def start(self, container, config, step):
        self.stage(container, config, step)
        self.docker('start', container)

    def voter_docker(self, container):
        return self.docker

    def sample(self, container):
        """Track the cgroup's lifetime peak; a restart starts a new cgroup."""
        if not self.inspect(container)['State']['Running']:
            return
        docker = self.voter_docker(container)
        peak = int(docker('exec', container, 'cat', '/sys/fs/cgroup/memory.peak'))
        limit = docker('exec', container, 'cat', '/sys/fs/cgroup/memory.max')
        require(limit.isdigit(), 'voter cgroup has no memory limit')
        old = self.peaks.get(container, {'memory_peak': 0, 'memory_max': int(limit)})
        self.peaks[container] = {'memory_peak': max(old['memory_peak'], peak), 'memory_max': int(limit)}

    def stop(self, container):
        self.sample(container)
        self.voter_docker(container)('stop', '--time', '60', container)
        state = self.inspect(container)['State']
        require(not state['Running'], 'voter did not stop')
        return state['ExitCode']

    def operator(self, config, step, volume=None):
        args = ['create', '--label', self.label, '--network', self.network, *OPERATOR,
                '-e', 'CELLULE_GROUP_ACTION=cg13-operator']
        if volume:
            args += ['-v', volume + ':/data']
        container = self.docker(*args, self.image)
        try:
            self.stage(container, config, step)
            result = subprocess.run(['docker', '--context', self.engine.context, 'start', '--attach', container],
                                    capture_output=True, text=True, timeout=900)
            state = self.inspect(container)['State']
            require(not state['Running'], 'operator did not join')
            text = self.redact(result.stdout + result.stderr)
            with (self.directory / 'operator.log').open('a') as stream:
                stream.write(f"{step['input'].get('step')}: exit {state['ExitCode']}\n{text}\n")
            require(state['ExitCode'] == 0, f"operator {step['input'].get('step')} failed: {text[-400:]}")
            return json.loads(result.stdout.strip().splitlines()[-1])
        finally:
            self.docker('rm', container)

    def memory(self, container):
        self.sample(container)
        require(container in self.peaks, 'no cgroup memory observation')
        return dict(self.peaks[container])

    def fence(self, owner, inventory):
        return fence_and_delete(self.docker, owner, inventory)

    def restart_probe(self, container):
        result = subprocess.run(['docker', '--context', self.engine.context, 'start', container],
                                capture_output=True, text=True, timeout=120)
        return result.returncode == 0

    def joined_stop(self, container):
        code = self.stop(container)
        state = self.inspect(container)['State']
        return {'joined': not state['Running'], 'exit_code': code, 'oom_killed': state['OOMKilled']}

    def redact(self, text):
        for secret in self.secrets:
            text = text.replace(secret, '[REDACTED]')
        return text

    def close(self, directory):
        """Join every owned container and keep its sanitized log beside the evidence."""
        present = self.docker('ps', '-aq', '--no-trunc', '--filter', 'label=' + self.label).split()
        for container in present:
            if self.inspect(container)['State']['Running']:
                self.docker('stop', '--time', '60', container)
            result = subprocess.run(['docker', '--context', self.engine.context, 'logs', container],
                                    capture_output=True, text=True, timeout=120)
            name = self.names.get(container, container[:12])
            (Path(directory) / f'{name}.log').write_text(self.redact(result.stdout + result.stderr))
