# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""CG-13 managed scenario drivers over cellule-perf-cell-group's managed roles.

A managed namespace starts with one full-range RF3 group. Every scenario
reaches the frozen four-group layout through three real managed splits, which
the voters' node-owned transition service executes and retires. The scenario's
own split of group 0 then runs consented through retirement (`published`) or
manually through seal authorization (`unpublished`).

After the load and the archive drain, one SDK fence challenge revokes the whole
old generation and the platform erases every old voter and disk. Stable groups
restore through the stable managed recovery, and an unpublished parent through
its transition recovery first. One recovery runs at a time. Replacement voters
run under a separately bound host identity. The SDK checks that identity
against the fenced host inventory.
"""
import collections
import hashlib
import json
from pathlib import Path
import re
import secrets
import sys
import threading
import time
import urllib.error

import cell_group_disaster_driver as driver
from cell_group_disaster_unmanaged import RETRY_MS, fence_key, sign, wait
from cell_group_resources import save
from raft_run import require

ROOT = Path(__file__).resolve().parents[2]
sys.path.append(str(ROOT / 'tools/multi-raft'))
from managed_group_fence import ManagedLauncher  # noqa: E402
from managed_group_voter import ManagedVoter, VoterFailure  # noqa: E402

PRINCIPAL = 'cg13-campaign'
NAMESPACE = bytes([2] * 16).hex()  # The frozen namespace the layout's routing order assumes.
# Replacement member IDs by slot. Staging refuses a member at or below the
# fenced lineages' highest member or their cuts' membership high-water mark.
REPLACEMENT_MEMBER = 101
# Errors returned before the SDK submitted a mutation.
DEFINITE = ('NotLeader', 'not the leader', 'Overloaded', 'NotReady', 'not ready', 'WrongHistory',
            'StaleRoute', 'stale route', 'control lane busy', 'data lane busy', 'different voter process')


def nonce():
    return secrets.token_hex(16)


def history_text(group):
    """The verifier's history: `group_id:incarnation_id` in lowercase hex."""
    return group['group_id'] + ':' + group['incarnation_id']


def selector(group):
    return {'group': list(bytes.fromhex(group['group_id'])),
            'incarnation': list(bytes.fromhex(group['incarnation_id']))}


def counter(result):
    return int.from_bytes(bytes.fromhex(result), 'big', signed=True)


def served(reply):
    """The history named by a reply's commit witness."""
    return bytes(reply['group']).hex() + ':' + bytes(reply['incarnation']).hex()


def classify(error):
    """Map a refused managed voter request to the ledger's outcomes."""
    reply = error.reply if isinstance(error.reply, dict) else {}
    message = str(reply.get('error', ''))
    if error.status is None:
        cause = error.__cause__
        if isinstance(cause, urllib.error.URLError) and isinstance(cause.reason, ConnectionRefusedError):
            return 'refused', 'unavailable voter'
        return 'ambiguous', type(cause).__name__ if cause is not None else 'unknown transport outcome'
    if reply.get('ambiguous') is True:
        return 'ambiguous', message
    if reply.get('outcome') == 'not_submitted' or reply.get('ambiguous') is False \
            or any(text in message for text in DEFINITE):
        return 'refused', message
    if error.status == 503:
        return 'ambiguous', message
    return 'failed', f'voter returned {error.status}: {message}'


class Backend:
    """Route each operation to the leader of its cell's group. Never retries."""

    def __init__(self, scenario, generation, owners, diagnostics):
        self.scenario, self.generation, self.owners = scenario, generation, owners
        self.diagnostics = diagnostics
        self.leaders = {}
        # A replay repeats its original request, including its retry deadline.
        self.retries = {}
        self._lock = threading.Lock()

    def note(self, kind, message):
        reason = re.sub(r'CommandId \{.*?\}', 'CommandId', message)
        with self._lock:
            self.diagnostics[f'{kind}: {reason[:400]}'] += 1

    def leader(self, source):
        slot = self.leaders.get(source['history'])
        if slot is not None:
            return slot
        for slot in source['slots']:
            try:
                value = self.scenario.status(self.generation, slot, source['group'])
            except VoterFailure:
                continue
            if value['ready'] and value['leader'] == source['members'][slot]:
                self.leaders[source['history']] = slot
                return slot
        self.note('refused', 'no ready leader')
        raise driver.Refused('no ready leader')

    def send(self, cell, action):
        source = self.owners[cell]
        slot = self.leader(source)
        try:
            return self.scenario.voter(self.generation, slot).call(action, timeout=20)
        except VoterFailure as error:
            outcome, message = classify(error)
            self.note(outcome, message)
            if outcome == 'refused':
                self.leaders.pop(source['history'], None)
                raise driver.Refused(message[:200]) from error
            if outcome == 'ambiguous':
                raise driver.Ambiguous(message[:200]) from error
            raise RuntimeError(message[:400]) from error

    def request(self, cell, identity):
        client, sequence = driver.identity_parts(identity)
        with self._lock:
            retry = self.retries.setdefault(identity, int(time.time() * 1000) + RETRY_MS)
        return {'action': 'write', 'cell': cell, 'incarnation': self.scenario.incarnation(cell),
                'session': list(client), 'sequence': sequence, 'retry_until_ms': retry, 'delta': 1, 's3': True}

    def write(self, cell, identity):
        value = self.send(cell, self.request(cell, identity))
        return {'value': counter(value['result']), 'version': value['version'], 'durability': value['durability'],
                'history': served(value), 'token': value['token']}

    def replay(self, cell, identity):
        value = self.send(cell, self.request(cell, identity))
        return {'value': counter(value['result']), 'durability': value['durability'], 'history': served(value)}

    def query(self, cell, minimum=None):
        return {'action': 'read', 'cell': cell, 'incarnation': self.scenario.incarnation(cell),
                'invocation': list(secrets.token_bytes(16)), 'minimum': minimum}

    def read(self, cell):
        value = self.send(cell, self.query(cell))
        return {'value': counter(value['result']), 'version': value['version'], 'history': served(value)}

    def probe(self, cell, token):
        """Whether the restored history accepted a source-history token."""
        source = self.owners[cell]
        try:
            self.scenario.voter(self.generation, self.leader(source)).call(self.query(cell, token), timeout=20)
        except VoterFailure as error:
            message = str((error.reply or {}).get('error', error.status))
            require('WrongHistory' in message,
                    'old-token probe failed without a definite refusal: ' + message[:200])
            return False
        return True


class ManagedScenario:
    """One managed scenario on a fresh deployment."""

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
        self.launcher = ManagedLauncher(self.private, self.scenario['owner'])
        self.key, public = fence_key(self.private)
        self.credentials = {'endpoint': platform.endpoint, 'bucket': 'cellule-cg13',
                            # The managed store accepts only isolated qualification prefixes.
                            'prefix': 'cellule-cg-dr-cg13-' + self.scenario['owner'],
                            'access': secrets.token_hex(10),
                            'secret': secrets.token_hex(32)}
        self.token, self.fence_public = secrets.token_hex(32), public
        self.model = {'format': 1, 'nodes': [], 'groups': {}, 'events': []}
        self.diagnostics = collections.Counter()
        self.splits = {}
        self.sources = []  # Fenced sources in range order.
        self.targets = []  # Restored histories in range order.
        self.incarnations = {}  # cell -> its current cell incarnation
        self.archive = {}  # history -> archive boundary row
        self.counters = {}  # container -> summed peer-seed bytes across process lifetimes
        self.transition = None
        self._voters = {}

    # -- deployment ------------------------------------------------------
    def save(self):
        save(self.private / 'state.json', self.model)
        self.evidence.save(self.witness)
        save(self.directory / 'diagnostics.json', {'outcomes': dict(self.diagnostics), 'splits': self.splits})

    def common(self):
        return dict(self.credentials, bucket_prefix='tenant/')

    def operator(self, mode, body, generation=0):
        """Run one managed operator process; a refused or failed step raises."""
        self.save()
        reply = self.platform.managed_operator(mode, body, generation=generation)
        require(reply.get('managed_recovery') == 'ok',
                f"managed {mode} refused: {json.dumps(reply.get('error', reply))[:400]}")
        return reply['result']

    def control(self, payload, generation=0):
        return self.operator('managed-recovery', dict(
            self.common(), connection=self.model['bootstrap']['connection'], principal=PRINCIPAL,
            namespace_id=NAMESPACE, fence_public=self.fence_public, capacity='cg13', command=payload),
            generation=generation)

    def bootstrap(self):
        self.model['bootstrap'] = self.operator('managed-bootstrap', dict(
            self.common(), cluster=list(bytes.fromhex(nonce())), incarnation=list(bytes.fromhex(nonce())),
            namespace=list(bytes.fromhex(NAMESPACE)), coordination_prefix='hosts/', namespace_prefix='managed/',
            image_storage='Extents' if self.cohort['image_mode'] == 'extents' else 'Materialized',
            replica_separation='Nodes',
            request={'id': list(bytes.fromhex(nonce())), 'operation': list(bytes.fromhex(nonce())),
                     'principal': PRINCIPAL, 'expected_revision': 1}))
        self.save()

    def scope(self):
        scope = self.model['bootstrap']
        return scope['catalog_id'], scope['namespace_digest']

    def client(self, row):
        """One protocol client per voter process; the launcher ledger is read once."""
        key = (row['container'], row['process'])
        voter = self._voters.get(key)
        if voter is None:
            catalog, namespace = self.scope()
            voter = ManagedVoter(self.launcher, row['generation'], row['container'], row['endpoint'], self.token,
                                 row['process'], catalog=catalog, namespace=namespace)
            self._voters[key] = voter
        return voter

    def row(self, generation, slot):
        return next(row for row in self.model['nodes'] if row['generation'] == generation and row['slot'] == slot)

    def rows(self, generation, slots):
        return [self.row(generation, slot) for slot in slots]

    def voter(self, generation, slot):
        return self.client(self.row(generation, slot))

    def status(self, generation, slot, group, timeout=5):
        return self.voter(generation, slot).call({'action': 'status', **selector(group)}, timeout=timeout)

    def incarnation(self, cell):
        return list(bytes.fromhex(self.incarnations[cell]))

    def revision(self):
        return self.control({'step': 'fleet_status'})['observed_revision']

    def voter_config(self, row, retained):
        return dict(self.common(), retained=retained, connection=self.model['bootstrap']['connection'],
                    principal=PRINCIPAL, token=self.token, node=list(bytes.fromhex(row['node'])),
                    disk=list(bytes.fromhex(row['disk'])), process=list(bytes.fromhex(row['process'])),
                    label=row['label'], server_name='localhost', bind=row['host'], advertise=row['host'],
                    peer_ports=row['peer_ports'], api_port=row['api_port'], fence_public=self.fence_public,
                    capacity='cg13', transition_service=True,
                    checkpoint_entries=getattr(self.platform, 'checkpoint_entries', 32),
                    **self.platform.tls_paths(row))

    def launch_voter(self, generation, slot):
        scope = self.model['bootstrap']
        host = self.platform.physical_host(generation)
        row = {'node': nonce(), 'disk': nonce(), 'process': nonce(), 'generation': generation, 'slot': slot,
               'label': f"cg13-{self.scenario['owner'][:8]}-{generation}-{slot}",
               **self.platform.managed_address(generation, slot)}
        descriptor = {'node_id': row['node'], 'disk_id': row['disk'], 'physical_host': host, 'label': row['label'],
                      'server_name': 'localhost', 'capability_digest': scope['capability_digest'],
                      'storage_instance': None}
        admitted = self.control({'step': 'register_node', 'request': {
            'catalog_id': scope['catalog_id'], 'request_id': nonce(), 'expected_revision': self.revision(),
            'descriptor': descriptor}})
        require(admitted['admission']['applied_revision'] > 0, 'node registration was not applied')
        name = row['label']
        row['volume'] = self.platform.managed_volume(generation, name)
        self.model['nodes'].append(row)
        self.save()

        def invoke():
            row['container'] = self.platform.launch_managed(name, row['volume'], self.voter_config(row, False), row)
            return row['container']
        self.launcher.launch(generation, name, row['volume'], invoke,
                             identity={'node': row['node'], 'disk': row['disk'], 'physical_host': host})
        self.witness.record('launch', generation=generation, container=row['container'], volume=row['volume'],
                            node=slot + 1)
        observed = wait(lambda: self.client(row).call({'action': 'observe'}), 120, 'managed voter boot')
        require(observed['catalog_id'] == scope['catalog_id'], 'voter opened another catalog')
        self.admit(row)
        self.save()
        return row

    def admit(self, row):
        """Capacity admission against the platform's attestation for this exact boot."""
        client = self.client(row)
        observed = client.call({'action': 'observe'})
        attestation = self.platform.attestation(row, observed, self.directory)
        for action in ('qualify_node', 'activate_node'):
            current = client.call({'action': 'observe'})
            try:
                client.call({'action': action, 'request': {
                    'catalog_id': self.model['bootstrap']['catalog_id'], 'request_id': nonce(),
                    'expected_revision': current['fleet_revision'], 'attestation': attestation}}, timeout=20)
            except VoterFailure as error:
                raise RuntimeError(f'{action} refused: {json.dumps(error.reply)[:400]}') from error

    def grant_origins(self, rows):
        revision = self.client(rows[0]).call({'action': 'observe'})['fleet_revision']
        for target in rows:
            for origin in rows:
                if origin is target:
                    continue
                self.client(target).call({
                    'action': 'grant_origin', 'revision': revision, 'node': list(bytes.fromhex(origin['node'])),
                    'disk': list(bytes.fromhex(origin['disk'])), 'process': list(bytes.fromhex(origin['process'])),
                    'label': origin['label'], 'server_name': 'localhost',
                    'addresses': [f"{origin['host']}:{port}" for port in origin['peer_ports']],
                    'read': True, 'write': True})

    def leader(self, source, generation=0, ready=True):
        """The voter whose own status names it the group's leader, or None."""
        for slot in source['slots']:
            try:
                value = self.status(generation, slot, source['group'])
            except VoterFailure:
                continue
            if value['leader'] == source['members'][slot] and (value['ready'] or not ready):
                return self.row(generation, slot)
        return None

    # -- layout ----------------------------------------------------------
    @staticmethod
    def source(group, roster, cells=None, index=None):
        return {'index': index, 'group': group, 'history': history_text(group), 'cells': cells,
                'slots': list(roster), 'members': {slot: number + 1 for number, slot in enumerate(roster)}}

    def provision_first(self):
        """One full-range group on slots 1-3, as every managed namespace starts."""
        scope = self.model['bootstrap']
        group = self.first
        rows = self.rows(0, [0, 1, 2])
        standby = self.control({'step': 'first_standby'})
        plan = {**standby, 'request_id': nonce(), 'operation_id': nonce(), 'expected_revision': self.revision(),
                'publication_id': nonce(), 'group_id': group['group_id'], 'incarnation_id': group['incarnation_id'],
                'creation_id': nonce(),
                'voters': [{'node_id': row['node'], 'member_id': index + 1} for index, row in enumerate(rows)]}
        self.control({'step': 'first_reserve', 'plan': plan})
        for step in ('first_publish', 'first_archive'):
            self.control({'step': step, 'request': {'plan': plan, 'request_id': nonce(),
                                                    'expected_revision': self.revision()}})
        ManagedVoter.start_cohort([self.client(row) for row in rows], scope['catalog_id'],
                                  scope['namespace_digest'], group['group_id'], group['incarnation_id'])
        self.model['groups']['first'] = {'group': group, 'slots': [0, 1, 2]}
        wait(lambda: self.leader(self.source(group, [0, 1, 2])), 120, 'first group leader')
        self.grant_origins(self.rows(0, range(self.cohort['nodes'])))
        self.save()
        return group

    def split_request(self, parent, pivot, rosters):
        scope = self.model['bootstrap']
        basis = self.control({'step': 'transition_basis'})
        operation = nonce()
        children = [{'group': {'group_id': nonce(), 'incarnation_id': nonce()}, 'request_id': nonce(),
                     'creation_id': nonce(),
                     'voters': [{'node_id': row['node'], 'member_id': index + 1}
                                for index, row in enumerate(self.rows(0, roster))]} for roster in rosters]
        request = {'catalog_id': scope['catalog_id'], 'namespace_id': NAMESPACE, 'operation_id': operation,
                   'request_id': nonce(), 'expected_fleet_revision': basis['fleet_revision'],
                   'expected_directory_digest': basis['directory_digest'], 'class': 'Counter',
                   'partition': {'split': {'parent': parent, 'pivot_cell': pivot}}, 'children': children}
        admitted = self.launcher.assign_histories(
            0, scope['catalog_id'], scope['namespace_digest'],
            [{'group': child['group']['group_id'], 'incarnation': child['group']['incarnation_id']}
             for child in children],
            lambda: self.control({'step': 'transition_admit', 'request': request}))
        common = {'catalog_id': scope['catalog_id'], 'namespace_id': NAMESPACE, 'operation_id': operation,
                  'plan_digest': admitted['plan_digest']}
        return operation, common, [child['group'] for child in children]

    def consented_split(self, parent, parent_slots, pivot, rosters):
        """A real managed split, executed and retired by the voters' transition service."""
        operation, common, children = self.split_request(parent, pivot, rosters)
        self.control({'step': 'transition_execute', 'request': dict(
            common, request_id=nonce(), expected_revision=self.revision())})

        def retired():
            status = self.control({'step': 'transition_status', 'operation': operation})
            services = {}
            for row in self.rows(0, parent_slots):
                try:
                    services[row['slot']] = self.client(row).call({'action': 'observe'}).get('transition_service')
                except VoterFailure as error:
                    services[row['slot']] = str(error)
            self.splits[operation[:8]] = {
                **{key: status.get(key) for key in ('phase', 'fleet_slot_held')}, 'services': services}
            self.save()
            return str(status.get('phase')).lower() == 'retired' and not status.get('fleet_slot_held')
        wait(lambda: retired() or None, 900, 'consented split ' + operation[:8], interval=3)

        def completed():
            # Retirement releases the Fleet slot before the services settle the
            # retired sources and complete the execution. A service drops its
            # operation only once no consented execution remains, so the split
            # has finished when every voter reports none.
            pending = {}
            for row in self.rows(0, range(self.cohort['nodes'])):
                service = self.client(row).call({'action': 'observe'})['transition_service']
                if service['operation_id'] is not None:
                    pending[row['slot']] = service['last_action']
            self.splits[operation[:8]]['pending'] = pending
            return not pending
        wait(lambda: completed() or None, 300, 'completion of split ' + operation[:8], interval=2)
        for child, roster in zip(children, rosters):
            wait(lambda child=child, roster=roster: self.leader(self.source(child, roster)), 120, 'split child leader')
        return children

    def frozen_layout(self):
        """Three managed splits from the first group to the frozen four groups."""
        first = self.provision_first()
        ordered = self.cells
        occupancy = self.cohort['occupancy']
        left, right = self.consented_split(first, [0, 1, 2], ordered[2 * occupancy], [[0, 1, 2], [2, 3, 4]])
        group2, group3 = self.consented_split(right, [2, 3, 4], ordered[3 * occupancy], [[2, 3, 4], [3, 4, 0]])
        group0, group1 = self.consented_split(left, [0, 1, 2], ordered[occupancy], [[0, 1, 2], [1, 2, 3]])
        for index, (group, row) in enumerate(zip((group0, group1, group2, group3), self.groups)):
            source = self.source(group, [slot - 1 for slot in row['slots']], row['cells'], index)
            self.sources.append(source)
            for cell in row['cells']:
                # Each cell's incarnation is its enrolling group's; splits keep it.
                self.incarnations[cell] = group['incarnation_id']
        self.evidence.record['groups'] = [{'history': row['history'], 'cells': row['cells'],
                                           'voters': [slot + 1 for slot in row['slots']]} for row in self.sources]
        self.save()

    def enroll(self):
        """Setup, not measurement: an enrollment refusal is retried under the same creation id."""
        for source in self.sources:
            for cell in source['cells']:
                creation = list(hashlib.sha256(b'enroll' + cell.encode()).digest()[:16])

                def attempt(source=source, cell=cell, creation=creation):
                    leader = self.leader(source)
                    if leader is None:
                        return None
                    return self.client(leader).call({
                        'action': 'enroll', 'cell': cell, 'incarnation': self.incarnation(cell),
                        'creation': creation, 's3': True}, timeout=20)
                wait(attempt, 120, 'enrollment of ' + cell)
                self.ledger.append('enroll', cell=cell, outcome='acknowledged', value=0)

    def setup(self):
        self.platform.start_store({**self.credentials, 'token': self.token})
        self.bootstrap()
        source = self.control({'step': 'fleet_status'})
        replacement = self.control({'step': 'fleet_status'}, generation=1)
        require(source == replacement, 'replacement relay did not open the exact source catalog')
        self.platform.confirm_store(source, replacement)
        # The launcher declares each deployment's histories before any launch.
        scope = self.model['bootstrap']
        self.first = {'group_id': nonce(), 'incarnation_id': nonce()}
        self.launcher.declare(0, scope['catalog_id'], scope['namespace_digest'],
                              [{'group': self.first['group_id'], 'incarnation': self.first['incarnation_id']}])
        for slot in range(self.cohort['nodes']):
            self.launch_voter(0, slot)
        self.frozen_layout()
        self.enroll()

    # -- scenario --------------------------------------------------------
    def run(self):
        try:
            self.setup()
            self.topology()
            self.backend = Backend(self, 0, self.owners(self.sources), self.diagnostics)
            self.operations = driver.Operations(self.ledger, self.backend, self.evidence.record['errors'])
            from cell_group_disaster import trace as frozen, cell_names
            driver.Load(self.operations, self.cohort['rate']).run(
                frozen(self.scenario['seed'], self.scenario['name'], self.scenario['arrivals'],
                       cell_names(self.cohort['cells'])), self.scenario['load_seconds'])
            self.drain()
            self.restore()
            self.restored_phase()
            self.retained_restart()
            self.joined_stop()
        except BaseException as error:
            detail = f'{type(error).__name__}: {error}'
            if isinstance(error, VoterFailure):
                detail += f' (status {error.status}: {json.dumps(error.reply)})'
            self.evidence.record['errors'].append(self.platform.redact(detail)[:1000])
            raise
        finally:
            try:
                self.ledger.close()
                self.save()
            finally:
                self.platform.close(self.directory)

    @staticmethod
    def owners(sources):
        return {cell: source for source in sources for cell in source['cells']}

    def topology(self):
        """Split group 0 before the load: consented through retirement, or seal-authorized only."""
        publication = self.scenario['publication']
        if publication != 'none':
            parent, pivot = self.sources[0], self.cohort['split']['pivot']
            rosters = [parent['slots'], parent['slots']]
            if publication == 'published':
                children = self.consented_split(parent['group'], parent['slots'], pivot, rosters)
            else:
                children = self.unpublished_split(parent, pivot, rosters)
            self.evidence.record['transition'] = {
                'parent': parent['history'], 'pivot': pivot, 'published': publication == 'published',
                'children': [{'history': history_text(child), 'cells': row['cells'], 'voters': row['slots']}
                             for child, row in zip(children, self.children)]}
            if publication == 'published':
                # The retired split no longer owns the topology; its children are stable groups.
                self.sources[0:1] = [self.source(child, parent['slots'], row['cells'], len(self.groups) + number)
                                     for number, (child, row) in enumerate(zip(children, self.children))]
        # The children's genesis already compacts their birth entries; a
        # reclaimed scenario must reclaim beyond this floor, not merely report it.
        self.floors = {source['history']: max(self.status(0, slot, source['group'])['reclaimed'] or 0
                                              for slot in source['slots']) for source in self.sources}
        self.save()

    def unpublished_split(self, parent, pivot, rosters):
        """Admit, prepare and authorize the seal of group 0's split, then stop before sealing."""
        operation, common, children = self.split_request(parent['group'], pivot, rosters)
        prepared = self.control({'step': 'transition_prepare', 'request': dict(common, request_id=nonce())})
        leader = wait(lambda: self.leader(parent), 120, 'split parent leader')
        try:
            self.client(leader).call({'action': 'authorize_seal', 'request': dict(
                common, request_id=nonce(), preparation_digest=prepared['preparation_digest'])}, timeout=20)
        except VoterFailure as error:
            raise RuntimeError(f'seal authorization refused: {json.dumps(error.reply)[:400]}') from error
        self.transition = {'operation': operation, 'common': common}
        return children

    def drain(self):
        """Wait for archive coverage of every applied entry and, when required, reclamation."""
        for source in self.sources:
            leader = wait(lambda: self.leader(source), 120, 'leader of ' + source['history'])
            applied = self.status(0, leader['slot'], source['group'])['applied']

            def covered():
                for slot in source['slots']:
                    value = self.status(0, slot, source['group'])
                    if value['archived'] is not None and value['archived'] >= applied:
                        return slot, value
                return None
            slot, value = wait(covered, 300, 'archive coverage of ' + source['history'])
            if self.scenario['reclaimed']:
                floor = self.floors[source['history']]

                def compacted():
                    reclaimed = self.status(0, slot, source['group'])['reclaimed']
                    return reclaimed if reclaimed is not None and reclaimed > floor else None
                reclaimed = wait(compacted, 300, 'log reclamation of ' + source['history'])
            else:
                reclaimed = value['reclaimed']
            # The raw local observation: a log reclaimed past its archive
            # coverage must fail verification, not be clamped. The archived
            # index is the cut each recovery's fence pins.
            self.archive[source['history']] = {'history': source['history'], 'acknowledged_index': applied,
                                               'archived_index': None, 'reclaimed_index': reclaimed}
        self.save()

    # -- recovery --------------------------------------------------------
    def restore(self):
        catalog, namespace = self.scope()
        for source in self.sources:
            source['replacement'] = {'group_id': nonce(), 'incarnation_id': nonce(), 'creation': nonce()}
        self.launcher.declare(1, catalog, namespace, [
            {'group': source['replacement']['group_id'], 'incarnation': source['replacement']['incarnation_id']}
            for source in self.sources])
        if self.transition is not None:
            # A transition owns the topology until its recovery settles, so the
            # sealed parent restores first; the Fleet slot then admits the rest.
            rounds = [('transition', self.sources[:1]), ('stable', self.sources[1:])]
        else:
            rounds = [('stable', self.sources)]
        for number, (kind, sources) in enumerate(rounds):
            operation = nonce()
            if kind == 'transition':
                challenge = self.stage_transition(operation, sources)
            else:
                challenge = self.stage_stable(operation, sources)
            fenced = self.fence(challenge, sources, first=number == 0)
            if number == 0:
                for slot in range(self.cohort['nodes']):
                    self.launch_voter(1, slot)
            self.recover(operation, challenge['selection'], fenced, sources)
        self.evidence.record['archive'] = [self.archive[source['history']] for source in self.sources]
        self.evidence.record['restore'] = {'histories': [
            {'history': target['history'], 'source': target['source'], 'cells': target['cells'],
             'voters': [slot + 1 for slot in target['slots']]} for target in self.targets]}
        self.backend = Backend(self, 1, self.owners(self.targets), self.diagnostics)
        self.operations.backend = self.backend
        self.save()

    def stage_transition(self, operation, sources):
        """Pin the unpublished parent's archive cut under the transition's recovery."""
        basis = self.control({'step': 'recovery_basis', 'operation': self.transition['operation']})
        require(basis['publication_digest'] is None and basis['parents'] == [sources[0]['group']],
                'transition recovery must select exactly the unpublished parent')
        holds = []
        for source in basis['parents']:
            intent = self.control({'step': 'hold_prepare', 'basis': basis, 'source': source})
            holds.append(self.control({'step': 'hold_acquire', 'basis': basis, 'source': source, 'intent': intent}))
        staged = self.control({'step': 'intent', 'basis': basis, 'operation': operation, 'holds': holds})
        return self.control({'step': 'challenge', 'operation': operation, 'intent_digest': staged['intent_digest']})

    def stage_stable(self, operation, sources):
        """Admit a stable recovery of exactly these groups and pin their archive cuts."""
        scope = self.model['bootstrap']
        groups = [source['group'] for source in sources]
        observed = self.control({'step': 'stable_sources', 'groups': groups})
        require(observed['groups'] == groups, 'stable recovery observed other sources')
        self.control({'step': 'stable_admit', 'request': {
            'catalog_id': scope['catalog_id'], 'namespace_id': NAMESPACE, 'operation_id': operation,
            'request_id': nonce(), 'expected_revision': observed['fleet_revision'],
            'directory_digest': observed['directory_digest'], 'groups': observed['groups']}})
        for attempt in range(5):
            # The basis pins the Fleet root: a concurrent Fleet write refuses
            # with Conflict, and the operator observes the basis again.
            basis = self.control({'step': 'stable_basis', 'operation': operation})
            require(basis['sources'] == groups, 'stable basis selected other sources')
            try:
                holds = []
                for source in basis['sources']:
                    intent = self.control({'step': 'stable_hold_prepare', 'basis': basis, 'source': source})
                    holds.append(self.control({'step': 'stable_hold_acquire', 'basis': basis, 'source': source,
                                               'intent': intent}))
                staged = self.control({'step': 'stable_intent', 'basis': basis, 'holds': holds})
                break
            except ValueError as error:
                if 'Conflict' not in str(error) or attempt == 4:
                    raise
        return self.control({'step': 'challenge', 'operation': operation, 'intent_digest': staged['intent_digest']})

    def fence(self, challenge, sources, first):
        """Revoke and erase every old writer once, then sign each recovery's fence."""
        expected = challenge['selection']['fence_digest']
        encoded = json.dumps(challenge['challenge'], separators=(',', ':')).encode()
        old = {row['container']: row['volume'] for row in self.model['nodes'] if row['generation'] == 0}
        if first:
            for container in old:
                self.evidence.record['resources'][container] = self.platform.memory(container)
        # Binding revokes every generation that declared a selected history:
        # the whole old generation, whose voters host every source.
        inventory = self.launcher.bind(expected, encoded)
        require(dict(inventory) == old and len(inventory) == len(old), 'the fence must revoke every old voter')
        if first:
            self.witness.record('inventory', generation=0,
                                containers=[{'container': container, 'volume': volume}
                                            for container, volume in inventory])
            for proof in self.platform.fence(self.scenario['owner'], inventory):
                self.witness.record('fenced', container=proof['container_id'], volume=proof['volume'],
                                    container_absent=proof['container_absent'], disk_absent=proof['disk_absent'])
            for container, _ in inventory:
                self.witness.record('restart_probe', container=container,
                                    accepted=self.platform.restart_probe(container))
            self.save()
        payload = self.launcher.certificate_payload(expected, self.platform.docker)
        fenced = self.control({'step': 'fence', 'selection': challenge['selection'],
                               'certificate': list(sign(self.key, payload))})
        require(fenced['fence_digest'] == expected and fenced['ranges'] == len(sources),
                'different persisted SDK fence')
        by_group = {source['group']['group_id']: source for source in sources}
        for cut in fenced['cuts']:
            source = by_group[cut['group']]
            require(cut['incarnation'] == source['group']['incarnation_id'], 'fence pinned another history')
            self.archive[source['history']]['archived_index'] = cut['position']
        return fenced

    def recover(self, operation, selection, fenced, sources):
        """Stage, seed, publish, activate and settle one recovery, then retire its sources."""
        catalog, namespace = self.scope()
        by_group = {source['group']['group_id']: source for source in sources}
        ordered = [by_group[cut['group']] for cut in fenced['cuts']]
        require(len(ordered) == len(sources), 'one fenced cut per source required')
        # One topology mutation publishes every replacement, at the successor
        # of the highest source epoch.
        epoch = max(cut['epoch'] for cut in fenced['cuts']) + 1
        targets = []
        for source in ordered:
            new = source['replacement']
            group = {'group_id': new['group_id'], 'incarnation_id': new['incarnation_id']}
            target = {'group': group, 'history': history_text(group), 'cells': source['cells'],
                      'slots': list(source['slots']), 'source': source['history'], 'creation': new['creation'],
                      'epoch': epoch,
                      'members': {slot: REPLACEMENT_MEMBER + slot for slot in source['slots']}}
            targets.append(target)
        plan = self.control({'step': 'stage', 'selection': selection, 'replacements': [
            {'history': {'group': target['group']['group_id'], 'incarnation': target['group']['incarnation_id']},
             'creation': target['creation'], 'epoch': target['epoch'],
             'voters': [{'node': self.row(1, slot)['node'], 'member': target['members'][slot]}
                        for slot in target['slots']], 'learners': []} for target in targets]})
        selected = {'selection': selection, 'plan_digest': plan['plan_digest']}
        for target in targets:
            self.control({'step': 'reserve', 'basis': selected, 'history': {
                'group': target['group']['group_id'], 'incarnation': target['group']['incarnation_id']}})
        commitments = collections.defaultdict(set)
        hosting = sorted({slot for target in targets for slot in target['slots']})
        for slot in hosting:
            client = self.voter(1, slot)
            client.call({'action': 'reopen_recovery', 'selection': selection, 'plan_digest': plan['plan_digest']},
                        timeout=20)
            # One recovery preparation per process: release each before the next.
            for target in targets:
                if slot not in target['slots']:
                    continue
                group, incarnation = target['group']['group_id'], target['group']['incarnation_id']
                client.prepare_seed(catalog, namespace, group, incarnation)
                seeded = client.seed(catalog, namespace, group, incarnation)
                require(seeded['seeded'] and seeded['member'] == target['members'][slot]
                        and bytes(seeded['group']).hex() == group and bytes(seeded['incarnation']).hex() == incarnation
                        and seeded['plan_digest'] == plan['plan_digest'], 'wrong seed voter or history')
                commitments[group].add(seeded['commitment'])
                released = client.release_seed(catalog, namespace, group, incarnation, plan['plan_digest'],
                                               seeded['commitment'])
                require(released['released'], 'seed preparation release is unconfirmed')
        require(all(len(values) == 1 for values in commitments.values()), 'voters seeded different genesis')
        seeds = self.control({'step': 'select_seeds', 'basis': selected})
        request = {'operation': operation, 'plan_digest': plan['plan_digest'],
                   'seed_digest': seeds['seeds']['seed_digest']}
        self.control({'step': 'publish', 'basis': selected, 'seed_digest': request['seed_digest']})
        for target in targets:
            for slot in target['slots']:
                self.voter(1, slot).attach(catalog, namespace, target['group']['group_id'],
                                           target['group']['incarnation_id'], operation, plan['plan_digest'],
                                           request['seed_digest'])
        for target in targets:
            leader = wait(lambda: self.leader(target, 1, ready=False), 120, 'leader of ' + target['history'])
            self.activate(leader, target, request)
            activated = self.control({'step': 'activation', 'request': request, 'history': {
                'group': target['group']['group_id'], 'incarnation': target['group']['incarnation_id']}})
            require(activated['activation'] is not None, 'missing committed activation')
        settled = self.advance({'step': 'settle', 'request': request},
                               lambda value: value['promoted_ranges'] == value['total_ranges'], 'settlement')
        require(settled['total_ranges'] == len(targets), 'settlement covers other ranges')
        complete = self.control({'step': 'complete', 'request': request})
        self.control({'step': 'release', 'request': request, 'completion': complete['completion']})
        self.targets.extend(targets)
        for target in targets:
            for cell in target['cells']:
                # Recovery creates fresh cell incarnations: the replacement group's.
                self.incarnations[cell] = target['group']['incarnation_id']
        # Pending-recovery owners keep their non-serving fence until they
        # reopen their disks under the released receipt and the current boot.
        self.restart(hosting)
        self.advance({'step': 'retire', 'request': request, 'completion': complete['completion']},
                     lambda value: value['retired_histories'] == value['total_histories']
                     and value['fleet_slot_released'], 'retirement')
        self.save()

    def advance(self, payload, done, label, rounds=30):
        """Repeat one exact batched step until it reports completion."""
        for _ in range(rounds):
            value = self.control(payload)
            if done(value):
                return value
        raise RuntimeError(f'recovery {label} remains incomplete: {json.dumps(value)[:300]}')

    def activate(self, leader, target, request):
        """An Accepted proposal is reconciled with the same request; a refusal raises."""
        catalog, namespace = self.scope()
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            result = self.client(leader).activate(catalog, namespace, target['group']['group_id'],
                                                  target['group']['incarnation_id'], request['operation'],
                                                  request['plan_digest'], request['seed_digest'])
            if result['applied'] is not None:
                return result
            time.sleep(0.1)
        raise RuntimeError('activation proposal remains unconfirmed; reconcile the original request')

    # -- new generation --------------------------------------------------
    def sample(self, row):
        """Sum peer-seed bytes across process lifetimes; counters restart with each process."""
        try:
            value = self.client(row).call({'action': 'observe'})
        except VoterFailure as error:
            raise RuntimeError(f"peer-seed counters unobservable on slot {row['slot'] + 1}") from error
        self.counters[row['container']] = (self.counters.get(row['container'], 0)
                                           + value['recovery_peer_received_bytes'])

    def restart(self, slots):
        """Retained restart of new voters, each under a new process identity."""
        for slot in slots:
            row = self.row(1, slot)
            self.sample(row)
            require(self.platform.stop(row['container']) == 0, f'new voter {slot + 1} did not stop cleanly')
            row['process'] = nonce()
            self.save()
            config = self.voter_config(row, True)
            self.launcher.restart(row['container'], lambda: self.platform.start_managed(row['container'], config))
            self.witness.record('restart', container=row['container'])
            wait(lambda: self.client(row).call({'action': 'observe'}), 120, 'managed voter restart')
            self.admit(row)
        self.grant_origins(self.rows(1, range(self.cohort['nodes'])))
        for target in self.targets:
            wait(lambda: self.leader(target, 1), 120, 'serving leader of ' + target['history'])
        self.save()

    def replicas(self):
        """Each restored voter's own image, once it applied its leader's position."""
        rows = []
        for target in self.targets:
            leader = wait(lambda: self.leader(target, 1), 120, 'leader of ' + target['history'])
            position = self.status(1, leader['slot'], target['group'])['applied']
            for slot in target['slots']:
                wait(lambda: self.status(1, slot, target['group'])['applied'] >= position, 120, 'replica catch-up')
                for cell in target['cells']:
                    value = self.voter(1, slot).call(dict(self.backend.query(cell), stale=True), timeout=20)
                    require(value['served_by'] == target['members'][slot], 'replica read served by another member')
                    rows.append({'cell': cell, 'node': slot + 1, 'history': served(value),
                                 'value': counter(value['result']), 'version': value['version']})
        return rows

    def callbacks(self):
        return {row['container']: self.client(row).call({'action': 'observe'})['callbacks']
                for row in self.rows(1, range(self.cohort['nodes']))}

    def restored_phase(self):
        restore = self.evidence.record['restore']
        restore['replicas'] = self.replicas()
        before = self.callbacks()
        restored = driver.Restored(self.operations, self.cells)
        restored.replays()
        restore['old_tokens'] = restored.old_tokens(self.backend.probe)
        after = self.callbacks()
        restore['callbacks'] = {container: after[container] - before[container] for container in before}
        restored.fresh()
        restored.reads()
        self.save()

    def retained_restart(self):
        self.restart(range(self.cohort['nodes']))
        self.evidence.record['restore']['retained'] = self.replicas()
        self.save()

    def joined_stop(self):
        restore = self.evidence.record['restore']
        stops = []
        for row in self.rows(1, range(self.cohort['nodes'])):
            self.sample(row)
            stops.append({'container': row['container'], **self.platform.joined_stop(row['container'])})
            # The stop sampled the voter last; this reads its complete peak.
            self.evidence.record['resources'][row['container']] = self.platform.memory(row['container'])
        restore['peer_seed_bytes'] = {row['container']: self.counters[row['container']]
                                      for row in self.rows(1, range(self.cohort['nodes']))}
        self.evidence.record['stops'] = stops
        # Retain the authority journal separately from credential-bearing configuration.
        with self.launcher.lock():
            save(self.directory / self.launcher.ledger_name, self.launcher.read())
        self.save()


def drive(platform_factory):
    def run(context):
        ManagedScenario(context, platform_factory(context)).run()
    # Campaign preflight refuses any driver not deploying on Docker.
    run.platform = platform_factory.name
    return run
