# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Run the managed disaster scenarios on two explicitly bound Docker engines."""
import hashlib
import ipaddress
import json
from pathlib import Path
import re
import subprocess

import cell_group_campaign as campaign
from cell_group_disaster_docker import DockerPlatform, LABEL, OPERATOR, ROOT, VOTER
from cell_group_disaster_unmanaged import wait
from cell_group_resources import Engine, save
from raft_disaster import owned_container
from raft_run import read_json, require

from managed_group_configuration import copy as copy_managed  # noqa: E402

GIB = 1024 ** 3
BINARY = 'cellule-perf-cell-group'
TLS_FILES = {'ca': 'ca.der', 'certificate': 'server.der', 'key': 'key.der'}
LOCAL_NETWORKS = tuple(ipaddress.ip_network(cidr) for cidr in ('10.0.0.0/8', '172.16.0.0/12', '192.168.0.0/16'))


def replacement_engine(settings):
    replacement = settings.get('disaster_replacement')
    require(isinstance(replacement, dict) and set(replacement) == {'context', 'engine_id', 'rustfs_host'},
            'managed disaster requires an explicit replacement engine and RustFS relay host')
    engine = Engine(replacement['context'], replacement['engine_id'])
    require(engine.context != settings['context'] and engine.identity != settings['engine_id'],
            'the managed disaster replacement must use a different Docker context and Engine')
    require(isinstance(replacement['rustfs_host'], str), 'RustFS relay host must be an explicit private IPv4 address')
    host = ipaddress.IPv4Address(replacement['rustfs_host'])
    require(any(host in network for network in LOCAL_NETWORKS),
            'RustFS relay host must be an explicit private IPv4 address')
    require(host not in campaign.network_pool(settings['network_cidr']),
            'RustFS relay host overlaps a planned Docker subnet')
    require(type(settings['port_base']) is int and 1024 <= settings['port_base'] <= 65525,
            'managed disaster needs eleven consecutive ports starting at port_base')
    return engine


def preflight(settings, nodes, source_build, labels):
    engine = replacement_engine(settings)
    # The replacement runs the 1-vCPU/1-GiB relay with the voters. Its
    # catalog probe joins before any voter is started. Keep one spare CPU/GiB.
    minimum = {'cpus': nodes + 2, 'memory_bytes': (nodes * 3 + 2) * GIB}
    vm = campaign.engine_info(engine, nodes, settings['network_cidr'], labels=labels, minimum=minimum)
    build = campaign.image_build(settings, engine, BINARY)
    require(build == source_build, 'replacement Docker image differs from the pinned source build')
    return {'context': engine.context, 'engine_id': engine.identity, 'vm': vm, 'build': build}


def physical_host(engine):
    """Local launcher identity, not evidence of separate hardware or domains."""
    return hashlib.sha256(('docker-daemon/' + engine.identity).encode()).hexdigest()[:32]


class ManagedDockerPlatform(DockerPlatform):
    """Keep source operations bound to the old engine even during replacement."""

    def __init__(self, context):
        super().__init__(context)
        self.replacement = replacement_engine(context.settings)
        target = context.preflight['replacement']
        self.build = context.preflight['build']
        require(target['context'] == self.replacement.context and target['engine_id'] == self.replacement.identity
                and target['build'] == self.build, 'replacement engine or build differs from preflight')
        self.image = self.build['image_id']
        self.nodes = context.cohort['nodes']
        self.rustfs_host = context.settings['disaster_replacement']['rustfs_host']
        self.relay = None
        self.store_probe = None
        self.networks = {}
        self.voters = {}
        self.fenced = {}
        self.restart_refused = set()

    def bound_engine(self, generation):
        require(type(generation) is int and generation in (0, 1), 'invalid managed Docker generation')
        engine = (self.engine, self.replacement)[generation]
        engine.bind()
        return engine

    def physical_host(self, generation):
        return physical_host(self.bound_engine(generation))

    def managed_address(self, generation, slot):
        require(type(generation) is int and generation in (0, 1)
                and type(slot) is int and 0 <= slot < self.nodes, 'invalid managed voter placement')
        port = self.port_base + 1 + generation * self.nodes + slot
        return {'host': self.host(generation, slot), 'peer_ports': [17000, 17001, 17002], 'api_port': 8080,
                'endpoint': f'http://127.0.0.1:{port}'}

    def tls_paths(self, row):
        return {key: '/config/' + name for key, name in TLS_FILES.items()}

    def network_id(self, engine):
        network = json.loads(engine.invoke('network', 'inspect', self.network))[0]
        require(network['Name'] == self.network and network['Labels'].get(LABEL) == self.owner
                and [row['Subnet'] for row in network['IPAM']['Config']] == [str(self.subnet)]
                and re.fullmatch(r'[0-9a-f]{64}', network['Id']), 'managed network identity or subnet differs')
        return network['Id']

    def start_store(self, config):
        self.engine.bind()
        self.replacement.bind()
        super().start_store(config)
        self.networks[0] = self.network_id(self.engine)
        self.replacement.invoke('network', 'create', '--label', self.label, '--subnet',
                                str(self.subnet), self.network)
        self.networks[1] = self.network_id(self.replacement)
        require(self.networks[0] != self.networks[1], 'replacement reused the source Docker network')
        self.relay = self.replacement.invoke(
            'create', '--label', self.label, '--restart=no', '--name', f'cellule-cg13-{self.owner}-relay',
            '--network', self.network, '--network-alias', 'rustfs', '--cpus', '1', '--memory', '1g',
            '--memory-swap', '1g', '-e', 'CELLULE_GROUP_ACTION=managed-s3-relay', self.image)
        relay = owned_container(self.replacement.invoke, self.relay, self.owner)
        require(not relay['Mounts'] and not relay['HostConfig']['PortBindings'],
                'managed RustFS relay must keep an isolated network and no disk')
        copy_managed(self.replacement.context, self.relay, self.owner,
                     {'config.json': json.dumps({'upstream': f'{self.rustfs_host}:{self.port_base}'}).encode()})
        self.replacement.invoke('start', self.relay)
        wait(lambda: '"managed_relay":"ready"' in self.replacement.invoke('logs', self.relay),
             30, 'managed RustFS relay ready')

    def confirm_store(self, source, replacement):
        """Record catalog status read through both independent engine paths."""
        require(source == replacement and type(source.get('observed_revision')) is int
                and source['observed_revision'] > 0, 'managed store status differs or is unobserved')
        self.store_probe = {'source': source, 'replacement': replacement}
        self.save_placement()

    def managed_volume(self, generation, name):
        engine = self.bound_engine(generation)
        require(name not in engine.invoke('volume', 'ls', '--format', '{{.Name}}').split(),
                'managed voter disk must be new')
        created = engine.invoke('volume', 'create', '--label', self.label, name)
        info = json.loads(engine.invoke('volume', 'inspect', created))[0]
        require(created == name and info['Name'] == name and info['Labels'].get(LABEL) == self.owner,
                'managed Docker disk ownership differs')
        return name

    def launch_managed(self, name, volume, config, row):
        generation, slot = row['generation'], row['slot']
        address = self.managed_address(generation, slot)
        engine = self.bound_engine(generation)
        require(self.store_probe is not None, 'both engine paths must observe the same managed store before launch')
        if generation == 1:
            source = {container for container, voter in self.voters.items() if voter['generation'] == 0}
            require(len(source) == self.nodes and source == self.fenced.keys() == self.restart_refused,
                    'replacement must wait for the exact source container and disk fence and restart probes')
        require(all(row[key] == value for key, value in address.items())
                and all((voter['generation'], voter['slot']) != (generation, slot)
                        for voter in self.voters.values()), 'managed Docker slot differs or was reused')
        info = json.loads(engine.invoke('volume', 'inspect', volume))[0]
        require(info['Name'] == volume and info['Labels'].get(LABEL) == self.owner,
                'managed Docker disk ownership differs before launch')
        port = address['endpoint'].rsplit(':', 1)[-1]
        container = engine.invoke('create', '--label', self.label, '--restart=no', '--name', name,
                                  '--network', self.network, '--ip', address['host'], *VOTER,
                                  '-p', f"127.0.0.1:{port}:{address['api_port']}", '-v', volume + ':/data',
                                  '-e', 'CELLULE_GROUP_ACTION=managed-node', self.image)
        require(container not in self.voters, 'reused managed voter container identity')
        self.voters[container] = {'generation': generation, 'slot': slot, 'volume': volume, 'name': name,
                                  'host': address['host'], 'capacity': []}
        self.names[container] = name
        self.start_managed(container, config)
        return container

    def voter_docker(self, container):
        return self.bound_engine(self.voters[container]['generation']).invoke

    def inspect(self, container):
        row = self.voters[container]
        value = owned_container(self.voter_docker(container), container, self.owner)
        attached = value['NetworkSettings']['Networks']
        require(value['Name'] == '/' + row['name'] and value['Image'] == self.image
                and len(value['Mounts']) == 1 and value['Mounts'][0]['Type'] == 'volume'
                and value['Mounts'][0]['Name'] == row['volume'] and value['Mounts'][0]['Destination'] == '/data'
                and set(attached) == {self.network},
                'managed Docker voter lost its owned image, network or retained disk')
        if value['State']['Running']:
            require(attached[self.network]['IPAddress'] == row['host']
                    and attached[self.network]['NetworkID'] == self.networks[row['generation']],
                    'managed Docker voter IP or network changed')
        else:
            require(self.network_id(self.bound_engine(row['generation'])) == self.networks[row['generation']],
                    'managed Docker voter stopped with another network')
        return value

    def start_managed(self, container, config):
        engine = self.bound_engine(self.voters[container]['generation'])
        require(not self.inspect(container)['State']['Running'], 'managed voter is already running')
        files = {'config.json': json.dumps(config).encode()}
        fixtures = ROOT / 'crates/cellule/transport/tcp/fixtures'
        files.update({name: (fixtures / name).read_bytes() for name in TLS_FILES.values()})
        copy_managed(engine.context, container, self.owner, files)
        engine.invoke('start', container)
        self.inspect(container)

    def managed_operator(self, mode, body, generation=0):
        require(mode in ('managed-bootstrap', 'managed-recovery')
                and (generation == 0 or (mode == 'managed-recovery' and body['command']['step'] == 'fleet_status')),
                'only the managed store observation runs on the replacement engine')
        engine = self.bound_engine(generation)
        container = engine.invoke('create', '--label', self.label, '--network', self.network, *OPERATOR,
                                  '-e', f'CELLULE_GROUP_ACTION={mode}', self.image)
        try:
            copy_managed(engine.context, container, self.owner, {'config.json': json.dumps(body).encode()})
            result = subprocess.run(['docker', '--context', engine.context, 'start', '--attach', container],
                                    capture_output=True, text=True, timeout=900)
            state = owned_container(engine.invoke, container, self.owner)['State']
            require(not state['Running'], 'managed operator did not join')
            lines = [line for line in result.stdout.splitlines() if line.startswith('{')
                     and '"managed_recovery"' in line]
            with (self.directory / 'operator.log').open('a') as stream:
                stream.write(f"{generation} {mode}: exit {state['ExitCode']}\n"
                             + self.redact(result.stdout + result.stderr) + '\n')
            require(lines, f'managed {mode} printed no reply (exit {state["ExitCode"]})')
            reply = json.loads(lines[-1])
            require(state['ExitCode'] == result.returncode
                    and (state['ExitCode'] == 0 or reply.get('managed_recovery') != 'ok'),
                    'managed operator process exit contradicts its reply')
            return reply
        finally:
            engine.bind()
            state = owned_container(engine.invoke, container, self.owner)['State']
            if state['Running']:
                engine.invoke('stop', '--time', '60', container)
            engine.invoke('rm', container)

    def attestation(self, row, observed, directory):
        container = row['container']
        docker = self.voter_docker(container)
        actual = self.inspect(container)
        limits = actual['HostConfig']
        require(limits['NanoCpus'] == 10**9 and limits['Memory'] == limits['MemorySwap'] == 3 * GIB,
                'configured managed Docker voter limits changed')
        cpu = docker('exec', container, 'cat', '/sys/fs/cgroup/cpu.max').split()
        memory = int(docker('exec', container, 'cat', '/sys/fs/cgroup/memory.max'))
        swap = int(docker('exec', container, 'cat', '/sys/fs/cgroup/memory.swap.max'))
        require(len(cpu) == 2 and cpu[0].isdigit() and cpu[1].isdigit()
                and int(cpu[0]) == int(cpu[1]) > 0 and memory == 3 * GIB and swap == 0,
                'effective managed Docker limits differ from one CPU and 3 GiB without swap')
        boot = observed['boot']
        require(boot and all(bytes(boot[key]).hex() == row[key] for key in ('node', 'disk', 'process')),
                'capacity observation belongs to another node, disk or process')
        durable = observed['byte_capacity']
        used = int(docker('exec', container, 'du', '-sb', '/data').split()[0])
        available = int(docker('exec', container, 'df', '-B1', '--output=avail', '/data').split()[-1])
        current = int(docker('exec', container, 'cat', '/sys/fs/cgroup/memory.current'))
        require(0 <= current <= memory and 0 <= used <= durable <= used + available,
                'managed capacity is larger than measured backing or smaller than usage')
        measured = {'container': container, 'volume': row['volume'], 'boot': boot, 'process': row['process'],
                    'cpu_max': cpu, 'memory_max': memory, 'swap_max': swap, 'memory_current': current,
                    'durable_bytes_used': used, 'durable_bytes_available': available, 'durable_bytes': durable,
                    'profile_digest': observed['profile_digest']}
        raw = json.dumps(measured, sort_keys=True).encode()
        digest = hashlib.sha256(raw).hexdigest()
        reference = f'capacity-{digest}.json'
        (Path(directory) / reference).write_bytes(raw)
        self.voters[container]['capacity'].append(reference)
        self.save_placement()
        return {'boot': boot, 'profile_revision': 1,
                'profile_digest': list(bytes.fromhex(observed['profile_digest'])), 'cpu_millis': 1000,
                'memory_bytes': memory, 'durable_bytes': durable, 'engine_slots': observed['group_capacity'],
                'memory_swap_disabled': True, 'used_memory_bytes': current, 'used_durable_bytes': used,
                'evidence_digest': list(bytes.fromhex(digest)), 'evidence_reference': reference}

    def fence(self, owner, inventory):
        self.engine.bind()
        expected = {container: row['volume'] for container, row in self.voters.items() if row['generation'] == 0}
        require(owner == self.owner and len(expected) == self.nodes
                and len(inventory) == self.nodes and dict(inventory) == expected,
                'managed Docker fence must name every source voter and disk')
        proofs = super().fence(owner, inventory)
        self.fenced = {row['container_id']: row['volume'] for row in proofs
                       if row['container_absent'] and row['disk_absent']}
        require(self.fenced == expected, 'managed Docker fence did not erase the full source')
        return proofs

    def restart_probe(self, container):
        require(container in self.fenced, 'managed restart probe must name a fenced source voter')
        self.engine.bind()
        accepted = super().restart_probe(container)
        self.engine.bind()
        require(not accepted and container not in self.engine.invoke('ps', '-aq', '--no-trunc').split(),
                'fenced source Docker voter accepted restart or reappeared')
        self.restart_refused.add(container)
        return accepted

    def save_placement(self):
        save(self.directory / 'managed-docker.json', {
            'format': 1, 'owner': self.owner, 'store_probe': self.store_probe, 'relay': self.relay,
            'source': {'context': self.engine.context, 'engine_id': self.engine.identity, 'network': self.networks[0],
                       'physical_host': physical_host(self.engine)},
            'replacement': {'context': self.replacement.context, 'engine_id': self.replacement.identity,
                            'network': self.networks[1], 'physical_host': physical_host(self.replacement)},
            'voters': self.voters})

    def close(self, directory):
        failures = []
        for engine in (self.replacement, self.engine):
            try:
                engine.bind()
                present = engine.invoke('ps', '-aq', '--no-trunc', '--filter', 'label=' + self.label).split()
            except (OSError, ValueError, subprocess.SubprocessError) as error:
                failures.append(self.redact(str(error)))
                continue
            for container in present:
                try:
                    state = owned_container(engine.invoke, container, self.owner)['State']
                    if state['Running']:
                        engine.invoke('stop', '--time', '60', container)
                    require(not owned_container(engine.invoke, container, self.owner)['State']['Running'],
                            'owned managed Docker process did not join')
                    name = self.names.get(container, container[:12])
                    (Path(directory) / f'{name}.log').write_text(self.redact(engine.invoke('logs', container)))
                except (OSError, ValueError, subprocess.SubprocessError) as error:
                    failures.append(self.redact(str(error)))
        require(not failures, 'managed Docker cleanup failed: ' + '; '.join(failures))


def verify_launcher(directory, placement, fenced_histories, restored_histories):
    """Join the durable launch and revocation inventory to the placement evidence."""
    from cell_group_disaster import fields
    from managed_group_fence import ManagedLauncher, identifier, physical_identity

    journal = fields(read_json(directory / ManagedLauncher.ledger_name),
                     'format run_id revoked nodes deployments requests revoked_histories',
                     'managed launcher journal')
    require(type(journal['format']) is int and journal['format'] == 1
            and journal['run_id'] == placement['owner']
            and journal['revoked'] == [0] and type(journal['revoked'][0]) is int,
            'managed launch journal did not revoke the source generation')
    deployments = fields(journal['deployments'], '0 1', 'managed launch declarations')
    for histories in deployments.values():
        require(isinstance(histories, list) and histories
                and all(isinstance(history, str)
                        and re.fullmatch(r'[0-9a-f]{64}/[0-9a-f]{64}/[0-9a-f]{32}/[0-9a-f]{32}', history)
                        for history in histories)
                and histories == sorted(set(histories)), 'invalid managed launch histories')
    require(len({history.rsplit('/', 2)[0] for histories in deployments.values() for history in histories}) == 1,
            'managed launcher declarations span different namespaces')
    require(isinstance(journal['nodes'], list), 'missing durable launch inventory')
    voters, source_writers = dict(placement['voters']), set()
    for node in journal['nodes']:
        fields(node, 'generation name volume container_id identity', 'managed launch row')
        voter = voters.pop(node['container_id'], None)
        require(voter is not None and type(node['generation']) is int
                and all(node[key] == voter[key] for key in ('generation', 'name', 'volume')),
                'durable launch inventory differs from observed placement')
        identity = physical_identity(node['identity'])
        engine = placement['source' if node['generation'] == 0 else 'replacement']
        require(identity['physical_host'] == engine['physical_host'], 'durable launch used another host')
        boot = read_json(directory / voter['capacity'][0])['boot']
        require(all(bytes(boot[key]).hex() == identity[key] for key in ('node', 'disk')),
                'durable launch identity differs from its boot')
        if node['generation'] == 0:
            source_writers.add(tuple(identity[key] for key in ('node', 'disk', 'physical_host')))
    require(not voters, 'durable launch inventory omitted voters')

    requests = journal['requests']
    require(isinstance(requests, dict) and requests, 'missing durable fence requests')
    revoked = set()
    for digest, request in requests.items():
        identifier(digest, 32)
        fields(request, 'intent_digest directory_digest histories writers generations', 'managed fence request')
        identifier(request['intent_digest'], 32)
        identifier(request['directory_digest'], 32)
        histories, writers = request['histories'], request['writers']
        require(request['generations'] == [0] and type(request['generations'][0]) is int
                and isinstance(histories, list) and histories
                and all(isinstance(history, str) and history in deployments['0']
                        and history not in deployments['1'] for history in histories)
                and isinstance(writers, list) and writers
                and all(isinstance(writer, list) and all(isinstance(item, str) for item in writer)
                        and tuple(writer) in source_writers for writer in writers),
                'durable fence request differs from the source declaration')
        revoked.update(histories)
    require(journal['revoked_histories'] == sorted(revoked)
            and {':'.join(history.split('/')[-2:]) for history in revoked} == set(fenced_histories),
            'durable revocation differs from the fenced histories')
    require({':'.join(history.split('/')[-2:]) for history in deployments['1']} == set(restored_histories),
            'durable replacement declaration differs from the restored histories')


def verify_placement(directory, settings, checked, scenario, witness, resources):
    """Replay managed engine and boot observations against the fence inventory."""
    from cell_group_disaster import count, fields

    directory = Path(directory)
    record = fields(read_json(directory / 'managed-docker.json'),
                    'format owner store_probe relay source replacement voters', 'managed Docker evidence')
    require(record['format'] == 1 and record['owner'] == scenario['owner'], 'wrong managed Docker scenario')
    store = fields(record['store_probe'], 'source replacement', 'managed store observation')
    require(isinstance(store['source'], dict) and store['source'] == store['replacement']
            and count(store['source'].get('observed_revision'), 'store revision') > 0,
            'replacement engine did not read the source catalog')
    source = Engine(settings['context'], settings['engine_id'])
    replacement = replacement_engine(settings)
    target = checked['replacement']
    require(target['context'] == replacement.context and target['engine_id'] == replacement.identity
            and target['build'] == checked['build'], 'replacement build or engine drifted')
    networks = []
    for role, engine in (('source', source), ('replacement', replacement)):
        observed = fields(record[role], 'context engine_id network physical_host', 'managed Docker engine')
        require(observed['context'] == engine.context and observed['engine_id'] == engine.identity
                and observed['physical_host'] == physical_host(engine)
                and re.fullmatch(r'[0-9a-f]{64}', observed['network']),
                'managed Docker engine or physical host observation differs')
        networks.append(observed['network'])
    require(networks[0] != networks[1], 'managed Docker engines reused a network')
    voters = record['voters']
    require(not witness['escaped'] and isinstance(voters, dict)
            and set(voters) == set(witness['old']) | set(witness['new'])
            and re.fullmatch(r'[0-9a-f]{64}', record['relay']) and record['relay'] not in voters,
            'relay or managed voter placement differs from the fenced inventory')
    capacity_files = []
    seen_processes, seen_nodes, seen_disks = set(), set(), set()
    subnet = ipaddress.ip_network(scenario['subnet'])
    for generation, phase in enumerate(('old', 'new')):
        for container, launch in witness[phase].items():
            row = fields(voters[container], 'generation slot volume name host capacity', 'managed Docker voter')
            require(re.fullmatch(r'[0-9a-f]{64}', container) and row['generation'] == generation
                    and row['slot'] == launch['node'] - 1 and row['volume'] == launch['volume']
                    and row['name'] == row['volume']
                    and row['host'] == str(subnet[11 + 10 * generation + row['slot']]),
                    'managed voter did not launch in its pinned slot and generation')
            references = row['capacity']
            require(isinstance(references, list) and len(references) >= (1 if generation == 0 else 2)
                    and len(set(references)) == len(references), 'missing or reused managed boot measurements')
            sample = fields(resources[container], 'memory_peak memory_max', 'memory observation')
            sample_limit = count(sample['memory_max'], 'sampled memory limit')
            binding, epoch = None, 0
            for reference in references:
                require(re.fullmatch(r'capacity-[0-9a-f]{64}\.json', reference), 'invalid capacity evidence reference')
                path = directory / reference
                require(not path.is_symlink() and campaign.digest(path) == reference[9:-5],
                        'managed capacity evidence was changed')
                capacity = fields(read_json(path), 'container volume boot process cpu_max memory_max swap_max '
                                  'memory_current durable_bytes_used durable_bytes_available durable_bytes profile_digest',
                                  'managed capacity observation')
                boot = capacity['boot']
                require(isinstance(boot, dict) and all(isinstance(boot.get(key), list)
                        and len(boot[key]) == 16 and all(type(byte) is int and 0 <= byte <= 255 for byte in boot[key])
                        for key in ('node', 'disk', 'process')), 'invalid managed boot identity')
                identity = (bytes(boot['node']), bytes(boot['disk']))
                if binding is None:
                    require(identity[0] not in seen_nodes and identity[1] not in seen_disks,
                            'managed Docker voter reused a node identity or disk lineage')
                    seen_nodes.add(identity[0])
                    seen_disks.add(identity[1])
                    binding = identity
                process = bytes(boot['process']).hex()
                observed_epoch = count(boot.get('epoch'), 'boot epoch')
                require(identity == binding and observed_epoch > epoch
                        and process not in seen_processes and capacity['process'] == process
                        and capacity['container'] == container and capacity['volume'] == row['volume'],
                        'managed boot reused a process or changed its node or retained disk')
                seen_processes.add(process)
                epoch = observed_epoch
                cpu = capacity['cpu_max']
                memory = count(capacity['memory_max'], 'cgroup memory')
                require(isinstance(cpu, list) and len(cpu) == 2 and all(isinstance(item, str) and item.isdigit() for item in cpu)
                        and int(cpu[0]) == int(cpu[1]) > 0
                        and memory == 3 * GIB
                        and count(capacity['swap_max'], 'cgroup swap') == 0
                        and count(capacity['memory_current'], 'cgroup use') <= memory
                        and count(capacity['durable_bytes_used'], 'disk use')
                        <= count(capacity['durable_bytes'], 'disk capacity')
                        <= capacity['durable_bytes_used'] + count(capacity['durable_bytes_available'], 'disk available')
                        and re.fullmatch(r'[0-9a-f]{64}', capacity['profile_digest']),
                        'managed voter capacity differs from the physical measurements')
                require(sample_limit == memory, 'sampled memory limit differs from managed boot cgroup')
                capacity_files.append(reference)
    return capacity_files
