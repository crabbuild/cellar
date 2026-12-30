# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""CG-13 unmanaged scenario drivers over the cellule-perf-cell-group `cg13` roles.

A platform launches voters and one-shot operators and erases disks; the same
flow runs on Docker for campaign evidence and on native processes for
development. The controller owns the launch ledger and the Ed25519 fencing key;
neither enters a voter or operator. Groups restore one at a time, because the
directory holds one recovery lock.
"""
import collections
import hashlib
import re
import json
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request

import cell_group_disaster_driver as driver
from cell_group_resources import save
from raft_run import require

ROOT = Path(__file__).resolve().parents[2]
# Appended, so tools/perf modules keep precedence over same-named multi-raft ones.
sys.path.append(str(ROOT / 'tools/multi-raft'))
from group_fence import Launcher, PURPOSE  # noqa: E402

GENERATIONS = (0, 1)
# Writes stay retryable across restoration, so a replay returns its receipt.
# The voters accept retry windows of up to two hours.
RETRY_MS = 90 * 60 * 1000
# Entries between automatic checkpoints; each one lets the group's log be reclaimed.
CHECKPOINT_ENTRIES = 32
NO_PROXY = urllib.request.build_opener(urllib.request.ProxyHandler({}))


class Unavailable(Exception):
    """The voter could not be reached before sending the request."""


def history_text(group, incarnation):
    return bytes(group).hex() + ':' + bytes(incarnation).hex()


def source_history(index):
    return history_text([0x30 + index] * 16, [0x40 + index] * 16)


def restored_history(index):
    return history_text([0x60 + index] * 16, [0x68 + index] * 16)


class Voters:
    """Authenticated control requests to one generation's voters. Never retries."""

    def __init__(self, urls, token, timeout=25):
        self.urls, self.token, self.timeout = urls, token, timeout

    def call(self, slot, action, timeout=None):
        body = json.dumps(action, sort_keys=True).encode()
        request = urllib.request.Request(self.urls[slot] + '/control', data=body, method='POST',
                                         headers={'Authorization': 'Bearer ' + self.token,
                                                  'Content-Type': 'application/json'})
        try:
            with NO_PROXY.open(request, timeout=timeout or self.timeout) as response:
                return response.status, json.loads(response.read())
        except urllib.error.HTTPError as error:
            return error.code, json.loads(error.read() or b'{}')
        except urllib.error.URLError as error:
            if isinstance(error.reason, ConnectionRefusedError):
                raise Unavailable(str(error.reason)) from error
            raise

    def ok(self, slot, action, timeout=None):
        status, value = self.call(slot, action, timeout)
        require(status == 200, f"voter {slot + 1} refused {action['action']}: {value.get('error', status)}"[:400])
        return value


# Errors the SDK returns before submitting a mutation. Anything else after the
# request was sent leaves the outcome unknown.
DEFINITE = ('NotLeader', 'not the leader', 'Overloaded', 'NotReady', 'not ready', 'WrongHistory',
            'StaleRoute', 'stale route', 'no routed group', 'not routed to a group this voter hosts')


class Backend:
    """Route each operation to the current leader of its cell's group."""

    def __init__(self, voters, owners, slots, diagnostics=None):
        self.voters, self.owners, self.slots = voters, owners, slots
        self.leaders = {}
        # Outcome reasons, kept beside the ledger for diagnosis; never verified.
        self.diagnostics = collections.Counter() if diagnostics is None else diagnostics

    def note(self, kind, message):
        # Group by reason: drop per-command identities, keep the full cause.
        reason = re.sub(r'CommandId \{.*?\}', 'CommandId', message)
        key = f'{kind}: {reason[:400]}'
        self.diagnostics[key] += 1

    def leader(self, group, refresh=False):
        if refresh or group not in self.leaders:
            for slot in self.slots[group]:
                try:
                    status, value = self.voters.call(slot, {'action': 'status'}, timeout=5)
                except (OSError, Unavailable):
                    continue
                if status != 200:
                    continue
                row = next((row for row in value['groups'] if row['history'] == group), None)
                if row and row['ready'] and row['leader'] is not None:
                    member = row['leader']
                    # Members are 1 + slot + 10 * group (+100 in generation 1).
                    self.leaders[group] = (member - 1) % 10
                    break
            else:
                self.note('refused', 'no ready leader')
                raise driver.Refused('no ready leader')
        return self.leaders[group]

    def send(self, cell, action):
        group = self.owners[cell]
        slot = self.leader(group)
        try:
            status, value = self.voters.call(slot, action)
        except Unavailable as error:
            self.leaders.pop(group, None)
            self.note('refused', 'unavailable leader')
            raise driver.Refused(str(error)) from error
        except OSError as error:
            self.note('ambiguous', type(error).__name__)
            raise driver.Ambiguous(str(error)) from error
        if status == 200:
            return value
        message = value.get('error', '')
        # The SDK classifies command errors: a definite one did not commit.
        if value.get('ambiguous') is True:
            self.note('ambiguous', message)
            raise driver.Ambiguous(message[:200])
        if value.get('ambiguous') is False or any(text in message for text in DEFINITE):
            self.leaders.pop(group, None)
            self.note('refused', message)
            raise driver.Refused(message[:200])
        if status == 503:
            self.note('ambiguous', message)
            raise driver.Ambiguous(message[:200])
        raise RuntimeError(f'voter {slot + 1} returned {status}')

    def write(self, cell, identity):
        client, sequence = driver.identity_parts(identity)
        value = self.send(cell, {'action': 'command', 'cell': cell, 'client': client.hex(), 'sequence': sequence,
                                 'retry_until_ms': int(time.time() * 1000) + RETRY_MS})
        require(value['minimum_s3'], 'stored S3 minimum was downgraded')
        return {key: value[key] for key in driver.WRITE_REPLY}

    def replay(self, cell, identity):
        reply = self.write(cell, identity)
        return {key: reply[key] for key in driver.REPLAY_REPLY}

    def read(self, cell):
        value = self.send(cell, {'action': 'query', 'cell': cell, 'token': None})
        return {key: value[key] for key in driver.READ_REPLY}

    def probe(self, cell, token):
        """Whether the restored history accepted a source-history token."""
        group = self.owners[cell]
        status, value = self.voters.call(self.leader(group), {'action': 'query', 'cell': cell, 'token': token})
        if status == 200:
            return True
        require('WrongHistory' in value.get('error', ''), 'old-token probe failed without a definite refusal: '
                + value.get('error', str(status))[:200])
        return False


def wait(operation, seconds, label, interval=0.5):
    """Retry until `operation` returns something other than None or False; 0 is a slot."""
    deadline, last = time.monotonic() + seconds, None
    while time.monotonic() < deadline:
        try:
            value = operation()
            if value is not None and value is not False:
                return value
        except (OSError, ValueError, RuntimeError, Unavailable, driver.Refused) as error:
            last = f'{type(error).__name__}: {error}'[:300]
        time.sleep(interval)
    raise RuntimeError(f'bounded wait expired: {label} ({last})')


def sign(key, payload):
    """Ed25519 over the fence purpose; the private key never leaves the controller."""
    message = key.parent / 'fence-message'
    signature = key.parent / 'fence-signature'
    message.write_bytes(PURPOSE + payload)
    subprocess.run(['openssl', 'pkeyutl', '-sign', '-inkey', str(key), '-rawin', '-in', str(message),
                    '-out', str(signature)], check=True, capture_output=True, timeout=60)
    data = signature.read_bytes()
    require(len(data) == 64, 'unexpected Ed25519 signature length')
    return payload + data


def fence_key(directory):
    key = directory / 'controller-private.pem'
    subprocess.run(['openssl', 'genpkey', '-algorithm', 'ED25519', '-out', str(key)],
                   check=True, capture_output=True, timeout=60)
    key.chmod(0o600)
    public = directory / 'controller-public.der'
    subprocess.run(['openssl', 'pkey', '-in', str(key), '-pubout', '-outform', 'DER', '-out', str(public)],
                   check=True, capture_output=True, timeout=60)
    data = public.read_bytes()
    require(len(data) == 44 and data[:12].hex() == '302a300506032b6570032100', 'unexpected public key encoding')
    return key, list(data[12:])


class Scenario:
    """One unmanaged scenario on a fresh deployment."""

    def __init__(self, context, platform):
        self.context, self.platform = context, platform
        self.cohort, self.scenario = context.cohort, context.scenario
        self.directory = Path(context.directory)
        self.private = self.directory / 'config'
        self.private.mkdir(mode=0o700)
        executable = context.preflight['build']['binary_sha256']
        self.evidence = driver.Evidence(self.directory, self.cohort, self.scenario, executable, platform.name)
        self.witness = driver.Witness()
        self.ledger = driver.Ledger(self.directory / 'ledger.jsonl', platform.name)
        self.groups, self.children = driver.layout(self.cohort)
        self.cells = [cell for row in self.groups for cell in row['cells']]
        # Fenced sources by layout index; a published split replaces group 0
        # with its children (indexes after the source groups).
        self.sources = {index: {'history': source_history(index), 'cells': row['cells'],
                                'slots': [slot - 1 for slot in row['slots']]}
                        for index, row in enumerate(self.groups)}
        self.slots = {row['history']: row['slots'] for row in self.sources.values()}
        # Every slot needs a new voter, and a voter hosts at least one group.
        require({slot for slots in self.slots.values() for slot in slots} == set(range(self.cohort['nodes'])),
                'the layout leaves a node slot without a group')
        self.launcher = Launcher(self.private, self.scenario['owner'])
        self.key, public = fence_key(self.private)
        self.config = {
            'rooted': self.cohort['image_mode'] == 'extents', 'endpoint': platform.endpoint,
            'bucket': 'cellule-cg13', 'prefix': 'cellule-cg13-' + self.scenario['owner'],
            'access': secrets.token_hex(10), 'secret': secrets.token_hex(32), 'token': secrets.token_hex(32),
            'peers': [[{'host': platform.host(generation, slot), 'disk': list(secrets.token_bytes(16)),
                        'process': list(secrets.token_bytes(16))} for slot in range(self.cohort['nodes'])]
                      for generation in GENERATIONS],
            'fence_public': public, 'cells': self.cells, 'occupancy': self.cohort['occupancy'],
            'recoveries': [], 'checkpoint_entries': getattr(platform, 'checkpoint_entries', CHECKPOINT_ENTRIES)}
        self.diagnostics = collections.Counter()
        self.voters = [Voters({slot: platform.url(slot) for slot in range(self.cohort['nodes'])},
                              self.config['token']) for _ in GENERATIONS]
        self.containers = [{}, {}]  # generation -> slot -> container
        self.counters = {}  # container -> summed peer-seed bytes across process lifetimes
        self.seeded = set()  # replacement slots whose log a seed created
        self.pending = {}  # replacement slot -> volume seeded before its first launch

    # -- deployment ------------------------------------------------------
    def save(self):
        save(self.private / 'config.json', self.config)
        self.evidence.save(self.witness)
        save(self.directory / 'diagnostics.json', dict(self.diagnostics))

    def step(self, generation, slot, retained, payload=None):
        return {'generation': generation, 'slot': slot, 'retained': retained, 'input': payload or {}}

    def operator(self, payload, generation=0, slot=0, retained=False, volume=None):
        self.save()
        return self.platform.operator(self.config, self.step(generation, slot, retained, payload), volume)

    def launch(self, generation, slot):
        name = f"{self.scenario['owner']}-g{generation}-s{slot + 1}"
        volume = self.platform.volume(name)
        self.save()
        step = self.step(generation, slot, generation == 1)
        container = self.launcher.launch(generation, name, volume,
                                         lambda: self.platform.launch(name, volume, self.config, step))
        self.containers[generation][slot] = (container, volume)
        self.witness.record('launch', generation=generation, container=container, volume=volume, node=slot + 1)
        self.save()
        return container

    def status(self, generation, slot):
        return self.voters[generation].ok(slot, {'action': 'status'}, timeout=10)

    def leader(self, generation, group, slots, ready=True):
        """A replacement is not ready until activated; its activation needs only a leader."""
        def find():
            for slot in slots:
                try:
                    value = self.status(generation, slot)
                except (OSError, ValueError, Unavailable):
                    continue
                row = next((row for row in value['groups'] if row['history'] == group), None)
                if row and (row['ready'] or not ready) and row['leader'] is not None:
                    return (row['leader'] - 1) % 10
            return None
        return wait(find, 120, 'leader of ' + group)

    # -- scenario --------------------------------------------------------
    def run(self):
        try:
            self.provision()
            self.enroll()
            self.topology()
            trace = driver.Load(self.operations, self.cohort['rate'])
            from cell_group_disaster import trace as frozen, cell_names
            trace.run(frozen(self.scenario['seed'], self.scenario['name'], self.scenario['arrivals'],
                             cell_names(self.cohort['cells'])), self.scenario['load_seconds'])
            holds = self.drain()
            self.fence()
            self.restore(holds)
            self.restored_phase()
            self.retained_restart()
            self.joined_stop()
        except BaseException as error:
            self.evidence.record['errors'].append(f'{type(error).__name__}: {error}'[:1000])
            raise
        finally:
            self.ledger.close()
            self.save()
            self.platform.close(self.directory)

    def provision(self):
        self.platform.start_store(self.config)
        self.operator({'step': 'init'})
        for slot in range(self.cohort['nodes']):
            self.launch(0, slot)
        self.evidence.record['groups'] = [{'history': source_history(index), 'cells': row['cells'],
                                           'voters': row['slots']} for index, row in enumerate(self.groups)]
        for group, slots in self.slots.items():
            self.leader(0, group, slots)
        for slot in range(self.cohort['nodes']):
            wait(lambda: self.voters[0].ok(slot, {'action': 'archive'}, timeout=60), 120, 'archive registration')
        owners = {cell: source_history(index) for index, row in enumerate(self.groups) for cell in row['cells']}
        self.backend = Backend(self.voters[0], owners, self.slots, self.diagnostics)
        # The genesis snapshot already compacts the birth entries; a reclaimed
        # scenario must reclaim beyond this floor, not merely report it.
        self.floors = {}
        for group, slots in self.slots.items():
            self.floors[group] = max(row['reclaimed'] for slot in slots
                                     for row in self.status(0, slot)['groups'] if row['history'] == group)
        self.operations = driver.Operations(self.ledger, self.backend, self.evidence.record['errors'])
        self.save()

    def enroll(self):
        """Setup, not measurement: an enrollment refusal is retried with the same creation id."""
        for cell in self.cells:
            def attempt(cell=cell):
                return self.backend.send(cell, {'action': 'enroll', 'cell': cell})
            reply = wait(attempt, 120, 'enrollment of ' + cell)
            require(reply['enrolled'] and reply['value'] == 0, 'unexpected enrollment reply')
            self.ledger.append('enroll', cell=cell, outcome='acknowledged', value=0)

    def topology(self):
        """Split group 0 before the load: seal-authorized only, or published through retirement."""
        publication = self.scenario['publication']
        self.transition = None
        if publication == 'none':
            return
        pivot = self.cohort['split']['pivot']
        split = self.operator({'step': 'split', 'pivot': pivot})
        self.transition = split['transition']
        children = len(self.groups) + 0, len(self.groups) + 1
        require(split['children'] == [source_history(index) for index in children],
                'split children differ from the planned layout')
        self.evidence.record['transition'] = {
            'parent': source_history(0), 'pivot': pivot, 'published': False,
            'children': [{'history': history, 'cells': row['cells'], 'voters': row['slots']}
                         for history, row in zip(split['children'], self.children)]}
        self.save()
        if publication == 'published':
            self.publish_split(children)
            self.evidence.record['transition']['published'] = True
            self.save()

    def publish_split(self, children):
        """Seal, install, publish and activate the children, then retire the parent.

        The split then no longer owns the topology, so each child restores as
        a static group. One voter leads both children, because the proofs it
        records can only be constructed by their Raft leader.
        """
        parent = source_history(0)
        slots = self.sources[0]['slots']
        transition = {'transition': self.transition}
        leader = self.leader(0, parent, slots)
        sealed = self.voters[0].ok(leader, {'action': 'seal', **transition}, timeout=30)
        index = sealed.get('index', 0)
        for slot in slots:
            wait(lambda: self.applied_at(0, slot, parent) >= index, 120, 'sealed parent on every voter')
            wait(lambda: self.voters[0].ok(slot, {'action': 'hold', 'group': parent}, timeout=10)['archived'] >= index,
                 300, 'sealed parent archive')
        for slot in slots:
            wait(lambda: self.voters[0].ok(slot, {'action': 'install', **transition}, timeout=60), 300,
                 'child install')
        for slot in slots:
            wait(lambda: self.voters[0].ok(slot, {'action': 'attach_children', **transition}, timeout=60), 180,
                 'child attachment')
        first = slots[0]
        for history in (source_history(index) for index in children):
            def leads(history=history):
                status = self.voters[0].ok(first, {'action': 'status'}, timeout=10)
                row = next((row for row in status['groups'] if row['history'] == history), None)
                if row and row['leader'] is not None and (row['leader'] - 1) % 10 == first:
                    return True
                self.voters[0].ok(first, {'action': 'campaign', 'group': history}, timeout=10)
                return None
            wait(leads, 120, 'leadership of ' + history)
        wait(lambda: self.voters[0].ok(first, {'action': 'child_quorums', **transition}, timeout=30), 120,
             'child quorums')
        self.operator({'step': 'transfer-archive', **transition})
        self.operator({'step': 'publish-transfer', **transition})
        for index in children:
            self.operator({'step': 'bind-archive', 'group': index})
        wait(lambda: self.voters[0].ok(first, {'action': 'activate_children', **transition},
                                       timeout=30)['activated'], 120, 'child activation')
        for slot in slots:
            wait(lambda: self.voters[0].ok(slot, {'action': 'archive'}, timeout=60), 120, 'child archives')
        # A sealed parent keeps its Raft leader for retirement but never serves again.
        def retire():
            leader = self.leader(0, parent, slots, ready=False)
            return self.voters[0].ok(leader, {'action': 'retire_parent', **transition}, timeout=60)['retired']
        wait(retire, 300, 'parent retirement')
        # The children replace the retired parent as fenced sources.
        del self.sources[0]
        for index, row in zip(children, self.children):
            self.sources[index] = {'history': source_history(index), 'cells': row['cells'], 'slots': list(slots)}
        self.slots = {row['history']: row['slots'] for row in self.sources.values()}
        owners = {cell: row['history'] for row in self.sources.values() for cell in row['cells']}
        self.backend = Backend(self.voters[0], owners, self.slots, self.diagnostics)
        self.operations.backend = self.backend

    def applied_at(self, generation, slot, group):
        return next(row for row in self.status(generation, slot)['groups'] if row['history'] == group)['applied']

    def drain(self):
        """Wait for archive coverage of every applied entry and, when required, reclamation."""
        rows, holds = [], {}
        for index, source in sorted(self.sources.items()):
            group, slots = source['history'], source['slots']
            leader = self.leader(0, group, slots)
            applied = next(row for row in self.status(0, leader)['groups'] if row['history'] == group)['applied']

            def covered():
                for slot in slots:
                    status, value = self.voters[0].call(slot, {'action': 'hold', 'group': group}, timeout=10)
                    if status == 200 and value['archived'] >= applied:
                        return slot, value
                return None
            slot, hold = wait(covered, 300, 'archive coverage of ' + group)
            reclaimed = 0
            if self.scenario['reclaimed']:
                def compacted():
                    row = next(row for row in self.status(0, slot)['groups'] if row['history'] == group)
                    return row['reclaimed'] if row['reclaimed'] > max(self.floors.get(group, 0), 0) else None
                reclaimed = wait(compacted, 300, 'log reclamation of ' + group)
            else:
                row = next(row for row in self.status(0, slot)['groups'] if row['history'] == group)
                reclaimed = row['reclaimed']
            # The raw local observation: a log reclaimed past its archive
            # coverage must fail verification, not be clamped.
            rows.append({'history': group, 'acknowledged_index': applied, 'archived_index': hold['archived'],
                         'reclaimed_index': reclaimed})
            holds[index] = hold['hold']
        self.evidence.record['archive'] = rows
        self.save()
        return holds

    def fence(self):
        nodes = self.cohort['nodes']
        for slot, (container, _) in self.containers[0].items():
            self.evidence.record['resources'][container] = self.platform.memory(container)
        inventory = self.launcher.revoke_component({0: nodes})
        self.witness.record('inventory', generation=0,
                            containers=[{'container': container, 'volume': volume} for container, volume in inventory])
        for proof in self.platform.fence(self.scenario['owner'], inventory):
            self.witness.record('fenced', container=proof['container_id'], volume=proof['volume'],
                                container_absent=proof['container_absent'], disk_absent=proof['disk_absent'])
        for container, _ in inventory:
            self.witness.record('restart_probe', container=container, accepted=self.platform.restart_probe(container))
        self.inventory = {0: nodes}
        self.save()

    def certificate(self, digest):
        payload = self.launcher.certificate_payload(digest, self.inventory, self.platform.docker)
        return sign(self.key, payload).hex()

    def restore(self, holds):
        histories = []
        for index, hold in sorted(holds.items()):
            source = self.sources[index]['history']
            request = {'step': 'plan', 'group': index, 'hold': hold}
            if index == 0 and self.transition is not None:
                request['transition'] = self.transition
            plan = self.operator(request)
            certificate = self.certificate(plan['digest'])
            self.operator({'step': 'fence', 'request': plan['request'], 'certificate': certificate})
            self.stop_replacements()
            for slot in self.slots[source]:
                self.rotate(slot)
                volume = self.replacement_volume(slot)
                self.operator({'step': 'seed', 'request': plan['request'], 'certificate': certificate},
                              generation=1, slot=slot, retained=slot in self.seeded, volume=volume)
                self.seeded.add(slot)
            self.operator({'step': 'publish', 'request': plan['request']})
            self.config['recoveries'].append(list(bytes.fromhex(plan['request'])))
            self.start_replacements()
            target = restored_history(index)
            number = len(self.config['recoveries']) - 1
            def activate():
                leader = self.leader(1, target, self.slots[source], ready=False)
                return self.voters[1].ok(leader, {'action': 'activate', 'recovery': number}, timeout=30)['activated']
            wait(activate, 180, 'activation of ' + target)
            self.operator({'step': 'target-archive', 'request': plan['request']})
            histories.append({'history': target, 'source': source, 'cells': self.sources[index]['cells'],
                              'voters': [slot + 1 for slot in self.slots[source]]})
            self.evidence.record['restore'] = {'histories': histories}
            self.save()
        for slot in self.containers[1]:
            wait(lambda: self.voters[1].ok(slot, {'action': 'archive'}, timeout=60), 120, 'replacement archives')
        self.histories = histories
        owners = {cell: row['history'] for row in histories for cell in row['cells']}
        self.operations.backend = Backend(self.voters[1], owners, {row['history']: [v - 1 for v in row['voters']]
                                                                    for row in histories}, self.diagnostics)

    def replacement_volume(self, slot):
        if slot in self.containers[1]:
            return self.containers[1][slot][1]
        if slot not in self.pending:
            self.pending[slot] = self.platform.volume(f"{self.scenario['owner']}-g1-s{slot + 1}")
        return self.pending[slot]

    def rotate(self, slot):
        self.config['peers'][1][slot]['process'] = list(secrets.token_bytes(16))

    def stop_replacements(self):
        for slot, (container, _) in self.containers[1].items():
            self.sample(container, slot)
            self.platform.stop(container)

    def start_replacements(self):
        # Every seeded slot restarts with a new process identity, so peers
        # install one consistent roster.
        for slot in sorted(self.seeded):
            self.rotate(slot)
        self.save()
        for slot in sorted(self.seeded):
            if slot in self.containers[1]:
                container, volume = self.containers[1][slot]
                step = self.step(1, slot, True)
                self.launcher.restart(container, lambda: self.platform.start(container, self.config, step))
                self.witness.record('restart', container=container)
            else:
                name = f"{self.scenario['owner']}-g1-s{slot + 1}"
                volume = self.pending.pop(slot)
                step = self.step(1, slot, True)
                container = self.launcher.launch(1, name, volume,
                                                 lambda: self.platform.launch(name, volume, self.config, step))
                self.containers[1][slot] = (container, volume)
                self.witness.record('launch', generation=1, container=container, volume=volume, node=slot + 1)
        self.save()

    def sample(self, container, slot):
        """Sum peer-seed bytes across process lifetimes; counters restart with each process."""
        try:
            value = self.status(1, slot)
        except (OSError, ValueError, Unavailable) as error:
            raise RuntimeError(f'peer-seed counters unobservable on slot {slot + 1}') from error
        self.counters[container] = self.counters.get(container, 0) + value['recovery_peer_received_bytes']

    def applied(self, slot, group):
        return next(row for row in self.status(1, slot)['groups'] if row['history'] == group)['applied']

    def replicas(self):
        """Each restored voter's own image, once it applied its leader's position."""
        rows = []
        for history in self.histories:
            slots = [node - 1 for node in history['voters']]
            target = self.applied(self.leader(1, history['history'], slots), history['history'])
            for node in history['voters']:
                slot = node - 1
                wait(lambda: self.applied(slot, history['history']) >= target, 120, 'replica catch-up')
                for cell in history['cells']:
                    value = self.voters[1].ok(slot, {'action': 'query', 'cell': cell, 'token': None, 'stale': True})
                    rows.append({'cell': cell, 'node': node, 'history': value['history'],
                                 'value': value['value'], 'version': value['version']})
        return rows

    def restored_phase(self):
        restore = self.evidence.record['restore']
        restore['replicas'] = self.replicas()
        before = {slot: self.status(1, slot)['callbacks'] for slot in self.containers[1]}
        restored = driver.Restored(self.operations, self.cells)
        restored.replays()
        restore['old_tokens'] = restored.old_tokens(self.operations.backend.probe)
        after = {slot: self.status(1, slot)['callbacks'] for slot in self.containers[1]}
        restore['callbacks'] = {self.containers[1][slot][0]: after[slot] - before[slot] for slot in self.containers[1]}
        restored.fresh()
        restored.reads()
        self.save()

    def retained_restart(self):
        self.stop_replacements()
        for slot in self.containers[1]:
            self.rotate(slot)
        self.save()
        for slot, (container, _) in sorted(self.containers[1].items()):
            step = self.step(1, slot, True)
            self.launcher.restart(container, lambda: self.platform.start(container, self.config, step))
            self.witness.record('restart', container=container)
        for history in self.histories:
            self.leader(1, history['history'], [v - 1 for v in history['voters']])
        self.evidence.record['restore']['retained'] = self.replicas()
        self.save()

    def joined_stop(self):
        restore = self.evidence.record['restore']
        stops = []
        for slot, (container, _) in sorted(self.containers[1].items()):
            self.sample(container, slot)
            stops.append({'container': container, **self.platform.joined_stop(container)})
            # The stop sampled the cgroup last; this reads the complete peak.
            self.evidence.record['resources'][container] = self.platform.memory(container)
        restore['peer_seed_bytes'] = {self.containers[1][slot][0]: self.counters[self.containers[1][slot][0]]
                                      for slot in self.containers[1]}
        self.evidence.record['stops'] = stops
        self.save()


def drive(platform_factory):
    def run(context):
        Scenario(context, platform_factory(context)).run()
    # Campaign preflight refuses any driver not deploying on Docker.
    run.platform = platform_factory.name
    return run
