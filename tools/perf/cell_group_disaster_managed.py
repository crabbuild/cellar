# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""CG-13 managed scenario drivers over cellar-perf-cell-group's managed roles.

A managed namespace starts with one full-range RF3 group. Every scenario
reaches the frozen four-group layout through three real managed splits. The
voters' node-owned transition service executes and retires each consented
split. Only then does the scenario's own split of group 0 run, through the
manual steps that can stop where the scenario needs. Replacement voters run on
a second physical host. The SDK refuses a replacement on a fenced host, and
this driver never bypasses that rule.
"""
import hashlib
import json
from pathlib import Path
import secrets
import sys
import time

import cell_group_disaster_driver as driver
from cell_group_disaster_unmanaged import fence_key, sign, wait
from cell_group_resources import save
from raft_run import require

ROOT = Path(__file__).resolve().parents[2]
sys.path.append(str(ROOT / 'tools/multi-raft'))
from managed_group_fence import ManagedLauncher  # noqa: E402
from managed_group_voter import ManagedVoter, VoterFailure  # noqa: E402

PRINCIPAL = 'cg13-campaign'
NAMESPACE = bytes([2] * 16).hex()  # The frozen namespace the layout's routing order assumes.
GIB = 1024**3


def nonce():
    return secrets.token_hex(16)


def history_text(group):
    """The verifier's history: `group_id:incarnation_id` in lowercase hex."""
    return group['group_id'] + ':' + group['incarnation_id']


class ManagedScenario:
    """One managed scenario on a fresh deployment; this increment provisions the layout."""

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
        self.credentials = {'endpoint': platform.endpoint, 'bucket': 'cellar-cg13',
                            # The managed store accepts only isolated qualification prefixes.
                            'prefix': 'cellar-cg-dr-cg13-' + self.scenario['owner'],
                            'access': secrets.token_hex(10),
                            'secret': secrets.token_hex(32)}
        self.token, self.fence_public = secrets.token_hex(32), public
        self.model = {'format': 1, 'nodes': [], 'groups': {}, 'events': []}
        self.diagnostics = {}

    # -- deployment ------------------------------------------------------
    def save(self):
        save(self.private / 'state.json', self.model)
        self.evidence.save(self.witness)
        save(self.directory / 'diagnostics.json', self.diagnostics)

    def common(self):
        return dict(self.credentials, bucket_prefix='tenant/')

    def operator(self, mode, body):
        """Run one managed operator process; a refused or failed step raises."""
        self.save()
        reply = self.platform.managed_operator(mode, body)
        require(reply.get('managed_recovery') == 'ok',
                f"managed {mode} refused: {json.dumps(reply.get('error', reply))[:400]}")
        return reply['result']

    def control(self, payload):
        return self.operator('managed-recovery', dict(
            self.common(), connection=self.model['bootstrap']['connection'], principal=PRINCIPAL,
            namespace_id=NAMESPACE, fence_public=self.fence_public, command=payload))

    def bootstrap(self):
        self.model['bootstrap'] = self.operator('managed-bootstrap', dict(
            self.common(), cluster=list(bytes.fromhex(nonce())), incarnation=list(bytes.fromhex(nonce())),
            namespace=list(bytes.fromhex(NAMESPACE)), coordination_prefix='hosts/', namespace_prefix='managed/',
            image_storage='Extents' if self.cohort['image_mode'] == 'extents' else 'Materialized',
            replica_separation='Nodes',
            request={'id': list(bytes.fromhex(nonce())), 'operation': list(bytes.fromhex(nonce())),
                     'principal': PRINCIPAL, 'expected_revision': 1}))
        self.save()

    def client(self, row):
        scope = self.model['bootstrap']
        return ManagedVoter(self.launcher, row['generation'], row['container'], row['endpoint'], self.token,
                            row['process'], catalog=scope['catalog_id'], namespace=scope['namespace_digest'])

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
        row['volume'] = self.platform.volume(name)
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

    def rows(self, generation, slots):
        by_slot = {row['slot']: row for row in self.model['nodes'] if row['generation'] == generation}
        return [by_slot[slot] for slot in slots]

    # -- layout ----------------------------------------------------------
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
        wait(lambda: self.leader(group, [0, 1, 2]), 120, 'first group leader')
        self.grant_origins(self.rows(0, range(self.cohort['nodes'])))
        self.save()
        return group

    def leader(self, group, slots, generation=0, ready=True):
        for index, row in enumerate(self.rows(generation, slots)):
            try:
                value = self.client(row).call({'action': 'status', 'group': list(bytes.fromhex(group['group_id'])),
                                               'incarnation': list(bytes.fromhex(group['incarnation_id']))})
            except VoterFailure:
                continue
            if value['leader'] == index + 1 and (value['ready'] or not ready):
                return row
        return None

    def consented_split(self, parent, parent_slots, pivot, rosters):
        """A real managed split, executed and retired by the voters' transition service."""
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
        self.control({'step': 'transition_execute', 'request': {
            'catalog_id': scope['catalog_id'], 'namespace_id': NAMESPACE, 'operation_id': operation,
            'request_id': nonce(), 'expected_revision': self.revision(), 'plan_digest': admitted['plan_digest']}})

        def retired():
            status = self.control({'step': 'transition_status', 'operation': operation})
            services = {}
            for row in self.rows(0, parent_slots):
                try:
                    services[row['slot']] = self.client(row).call({'action': 'observe'}).get('transition_service')
                except VoterFailure as error:
                    services[row['slot']] = str(error)
            self.diagnostics['split ' + operation[:8]] = {
                **{key: status.get(key) for key in ('phase', 'fleet_slot_held')}, 'services': services}
            self.save()
            return str(status.get('phase')).lower() == 'retired' and not status.get('fleet_slot_held')
        wait(lambda: retired() or None, 900, 'consented split ' + operation[:8], interval=3)
        return [child['group'] for child in children]

    def frozen_layout(self):
        """Three managed splits from the first group to the frozen four groups."""
        first = self.provision_first()
        ordered = self.cells
        occupancy = self.cohort['occupancy']
        left, right = self.consented_split(first, [0, 1, 2], ordered[2 * occupancy], [[0, 1, 2], [2, 3, 4]])
        group2, group3 = self.consented_split(right, [2, 3, 4], ordered[3 * occupancy], [[2, 3, 4], [3, 4, 0]])
        group0, group1 = self.consented_split(left, [0, 1, 2], ordered[occupancy], [[0, 1, 2], [1, 2, 3]])
        self.sources = {}
        for index, (group, row) in enumerate(zip((group0, group1, group2, group3), self.groups)):
            slots = [slot - 1 for slot in row['slots']]
            self.sources[index] = {'group': group, 'history': history_text(group), 'cells': row['cells'],
                                   'slots': slots}
            wait(lambda group=group, slots=slots: self.leader(group, slots), 120, 'frozen group leader')
        self.evidence.record['groups'] = [{'history': row['history'], 'cells': row['cells'],
                                           'voters': [slot + 1 for slot in row['slots']]}
                                          for _, row in sorted(self.sources.items())]
        self.save()

    def enroll(self):
        """Setup, not measurement: an enrollment refusal is retried under the same creation id."""
        for index, source in sorted(self.sources.items()):
            for cell in source['cells']:
                creation = list(hashlib.sha256(b'enroll' + cell.encode()).digest()[:16])

                def attempt(source=source, cell=cell, creation=creation):
                    leader = self.leader(source['group'], source['slots'])
                    if leader is None:
                        return None
                    return self.client(leader).call({
                        'action': 'enroll', 'cell': cell,
                        'incarnation': list(bytes.fromhex(source['group']['incarnation_id'])),
                        'creation': creation, 's3': True}, timeout=20)
                wait(attempt, 120, 'enrollment of ' + cell)
                self.ledger.append('enroll', cell=cell, outcome='acknowledged', value=0)

    def setup(self):
        self.platform.start_store(self.credentials)
        self.bootstrap()
        # The launcher declares each deployment's histories before any launch.
        scope = self.model['bootstrap']
        self.first = {'group_id': nonce(), 'incarnation_id': nonce()}
        self.launcher.declare(0, scope['catalog_id'], scope['namespace_digest'],
                              [{'group': self.first['group_id'], 'incarnation': self.first['incarnation_id']}])
        for slot in range(self.cohort['nodes']):
            self.launch_voter(0, slot)
        self.frozen_layout()
        self.enroll()
