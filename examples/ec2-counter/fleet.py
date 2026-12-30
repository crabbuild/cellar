# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Drive the managed fleet from a separate private EC2 load generator."""
import hashlib
import json
from pathlib import Path
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2]/'tools/perf'))
from raft_fleet_operations import Run, node_id
from raft_groups import Layout
from raft_fleet import save_new, sync_existing
from raft_run import request, read_json, require
from configure import policy


class Fleet(Run):
    def __init__(self, root, *, dense=False):
        self.root = root
        self.token = (root/'token').read_text().strip()
        self.policy = policy((root/'bucket').read_text().strip(), dense=dense)
        self.layout = Layout(self.policy['cells'], self.policy['cells_per_group'], 'Counter')
        self.report = dict(run_id=self.policy['owner'], layout=self.layout.json(5))
        self.hosts = {x['node']: x for x in
                      (read_json(p)['ec2'] for p in root.glob('node-*.json'))}
        require(len({x['ip'] for x in self.hosts.values()}) == len(self.hosts),
                'each node requires a distinct address')

    def base(self, node):
        return f"http://{self.hosts[node]['ip']}:8082"

    def measure(self, node):
        host = self.hosts[node]
        view = self.status(node)
        used = max(host['used_memory_bytes'], view['bounded_buffer_bytes'])
        require(used < host['memory_bytes'], f"node {node} memory bound {used}")
        return dict(boot=view['boot'], profile_revision=1, profile_digest=view['profile_digest'],
                    cpu_millis=host['cpu_millis'], memory_bytes=host['memory_bytes'],
                    memory_swap_disabled=True, used_memory_bytes=used,
                    durable_bytes=self.policy['durable_bytes'], engine_slots=self.policy['group_capacity'],
                    used_durable_bytes=self.policy['resources']['durable_overhead_bytes'],
                    evidence_digest=host['evidence'], evidence_reference='ec2-1:'+bytes(host['evidence']).hex())

    def post(self, node, body):
        # BeginTopology reconciles a canonical retry before checking the
        # expected revision. A 503 can follow the committed catalog write.
        timeout = 305 if body['action'] == 'Confirm' and len(self.layout.groups) > 10 else 35
        for attempt in range(2):
            code, reply = request(self.base(node), '/fleet', self.token, method='POST',
                                  body=body, timeout=timeout)
            if attempt or code != 503 or body['action'] != 'BeginTopology':
                break
            print('reconciling unconfirmed BeginTopology with the saved request', flush=True)
            time.sleep(1)
        require(code == 200, f"node {node} {body['action']} HTTP {code}: {reply.get('error','unknown')}")
        return reply

    def command(self, node, key, make):
        # Retain exact identities and payloads across an interrupted controller.
        intent = self.root/f'{key}.intent'
        result = self.root/f'{key}.receipt'
        if not intent.exists():
            save_new(intent, dict(node=node, body=make()))
        original = read_json(intent)
        sync_existing(intent)
        require(original['node'] == node, 'operation target changed')
        if not result.exists():
            print('submitting', key, flush=True)
            save_new(result, self.post(node, original['body']))
        receipt = read_json(result)
        body = original['body']
        if body['action'] == 'BeginTopology':
            require(all(receipt.get(k) == v for k, v in body['request'].items()),
                    'scale-in receipt differs from the retained request')
        return receipt

    def qualify(self, phase):
        goal = 10 if phase == 'out' else 5
        keep = list(range(1, goal+1))
        start = time.monotonic()
        stop = start + (1200 if phase == 'base' else 3600)
        operation = None
        if phase == 'base':
            self.admit(keep)
            self.install_origins(keep)
            self.seed()
        elif phase == 'out':
            self.post(1, dict(action='StopTopology'))
            self.admit(keep[5:])
            self.install_origins(keep)
        elif phase == 'in':
            def removal():
                view = self.status(1)['topology']
                require(not view['active'] and view['placement']['converged']
                        and view['placement']['keep'] == list(map(node_id, range(1, 11))),
                        'scale-in requires a settled ten-node placement')
                op = hashlib.sha256((self.policy['owner']+'-in').encode()).hexdigest()[:32]
                return dict(action='BeginTopology', request=dict(
                    catalog_id=view['catalog_id'], operation_id=op,
                    expected_revision=view['observed_revision'], keep=list(map(node_id, keep)),
                    policy=self.policy['resources']['placement']))
            receipt = self.command(1, 'reduce', removal)
            require(receipt['keep'] == list(map(node_id, keep)), 'unexpected scale-in target')
            operation = receipt['operation_id']
        else:
            raise ValueError('expected base, out or in')
        self.post(1, dict(action='StartTopology'))
        print('waiting for placement', goal, flush=True)
        # A managed movement takes multiple authenticated S3 turns. Avoid a
        # tight loop of fresh root and host reads during learner startup.
        done = self.placement(stop, keep=keep, operation=operation, poll_interval=20)
        settled = time.monotonic() - start
        print('converged', goal, round(settled, 2), flush=True)
        windows = self.verify_placement(done, keep, stop)
        save_new(self.root/f'{phase}.placement', dict(seconds=settled, operation=done, windows=windows))
        print('verified three RF3 observations', goal, flush=True)

    def check_departures(self):
        """Pause the lab worker and verify evacuation before removing test instances."""
        proof = read_json(self.root/'in.placement')
        operation = proof['operation']['operation_id']
        revision = proof['windows'][-1]['revision']
        keep = list(map(node_id, range(1, 6)))

        def inspect(node):
            status = self.status(node)
            topology = status['topology']
            placement = topology['placement']
            require(status['revision'] == revision and topology['active'] is None
                    and placement['operation_id'] == operation and placement['converged']
                    and placement['keep'] == keep, 'scale-in placement changed')
            return status

        worker = inspect(1)['topology_worker']
        require(worker is None or not worker['work'], 'pending movement work')
        require(self.post(1, dict(action='StopTopology'))['running'] is False,
                'topology worker still running')
        for node in range(6, 11):
            status = inspect(node)
            require(status['groups'] == status['registered_histories'] == 0,
                    f'node {node} still hosts groups or histories')
        require(not inspect(1)['topology_running'], 'topology worker restarted')
        print('worker stopped and nodes 6–10 evacuated at revision', revision)


if __name__ == '__main__':
    fleet = Fleet(Path.cwd())
    if sys.argv[1] == 'check-departures':
        fleet.check_departures()
    else:
        fleet.qualify(sys.argv[1])
