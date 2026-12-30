# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Five-node, 50,000-counter qualification. Each invocation owns one phase."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import sys
import threading
import time

from fleet import Fleet, node_id, read_json, request, require, save_new
from measure import run
from verify import check_values

NODES = list(range(1, 6))


class DenseFleet(Fleet):
    def __init__(self, root):
        super().__init__(root, dense=True)
        require(sorted(self.hosts) == NODES, 'need five measured guests')
        for n in NODES:
            config = read_json(root/f'node-{n}.json')
            host = config.pop('ec2')
            require(config == self.policy and host['node'] == n and not host['start_balanced'],
                    'guest differs from the five-node policy')

    def enroll_cells(self, layout, initial):
        # Parallelize across groups only. The server derives each creation ID
        # from the immutable cell identity, independent of its current leader.
        groups = [[] for _ in layout.groups]
        for cell, ordinal in enumerate(layout.assignment):
            groups[ordinal].append(cell)
        stop = threading.Event()
        # The operator endpoint has a single nonblocking turn per host.
        turns = {n: threading.Lock() for n in NODES}

        def populate(cells):
            leader = None
            try:
                for cell in cells:
                    if stop.is_set():
                        return
                    receipt = self.root/f'cell-{cell}.receipt'
                    if receipt.exists():
                        result = read_json(receipt)
                    else:
                        body = dict(action='Enroll', cell=cell)
                        for attempt in range(5):
                            if leader is None:
                                leader = self.enrollment_leader(cell, layout.members(cell, initial),
                                                                layout.group(cell))
                            try:
                                with turns[leader]:
                                    code, result = request(self.base(leader), '/fleet', self.token,
                                                           method='POST', body=body, timeout=35)
                            except OSError:
                                if attempt == 4:
                                    raise
                            else:
                                if code == 200:
                                    save_new(receipt, result)
                                    break
                                require(code == 503 and attempt < 4,
                                        f'enrollment unresolved for cell {cell} HTTP {code}')
                            leader = None
                            time.sleep(.2*(attempt+1))
                    require(result['cell'] == cell and result['enrolled'] is True
                            and result['durability'] == 'Quorum', 'invalid enrollment receipt')
                print('seeded group', layout.assignment[cells[0]], len(cells), flush=True)
            except Exception:
                stop.set()
                raise

        with ThreadPoolExecutor(max_workers=10) as pool:
            list(pool.map(populate, groups))

    def seed_dense(self):
        self.admit(NODES)
        self.install_origins(NODES)
        self.seed(initial=5)

    def qualify_dense(self):
        self.post(1, dict(action='StartTopology'))
        deadline = time.monotonic()+1800
        done = self.placement(deadline, keep=NODES, poll_interval=20)
        windows = self.verify_placement(done, NODES, deadline)
        require(all(len(w['memberships']) == 50 and w['memberships'] == windows[0]['memberships']
                    and all(w['copies'][node_id(n)] == 30 for n in NODES) for w in windows),
                'unbalanced or changing voter assignment')
        save_new(self.root/'dense.placement', dict(windows=windows, operation=done))
        print('verified 50 groups across five nodes', flush=True)

    def record_usage(self, phase):
        observations = []
        for node in NODES:
            code, data = request(self.base(node), '/metrics', self.token, timeout=15)
            require(code == 200, 'missing node metrics')
            resources = data['resources']
            control = resources['control']
            collection = resources['collection']
            # Exclude transient control requests and any mark pass already
            # running. The long-lived leases must coexist with a full pass.
            retained = resources['control_services']['bytes']
            require(collection['running'] and not collection['failures']
                    and retained+collection['working_bytes'] <= control['max_bytes'],
                    f'node {node} cannot fund extent reclamation')
            observations.append(dict(node=node, control=control, retained=retained, collection=collection,
                                     sql_refusals=sum(int(row['value']) for row in
                                         data['performance']['counters']
                                         if row['name'] == 'sql_stage_execution_refusals')))
        save_new(self.root/f'{phase}.usage', observations)

    def load(self, phase):
        evidence = read_json(self.root/'dense.placement')
        revision = evidence['windows'][-1]['revision']
        members = evidence['windows'][-1]['memberships']

        def stable():
            status = self.status(1)
            topology = status['topology']
            require(status['revision'] == revision and topology['active'] is None
                    and topology['placement']['operation_id'] == evidence['operation']['operation_id']
                    and topology['placement']['converged'], 'placement changed during test')

        stable()
        self.record_usage(phase)
        prior = {'sweep': None, 'steady': 'sweep', 'audit': 'steady'}[phase]
        values = read_json(self.root/f'{prior}.metrics')['values'] if prior else [0]*self.layout.total
        if phase == 'audit':
            check_values(self, members, values, self.root/'dense.verified', workers=20)
            self.record_usage('after-audit')
            stable()
            return
        seconds = None if phase == 'sweep' else 60
        save_new(self.root/f'{phase}.started', dict(seconds=seconds, expected=values))
        report = run(self, phase, seconds, values, members,
                     failure_path=self.root/f'{phase}.unresolved')
        stable()
        require(report['read']['count'] == report['mutate']['count']
                == sum(report['values'])-sum(values), 'incorrect acknowledged total')
        if phase == 'sweep':
            require(report['values'] == [1]*self.layout.total, 'incomplete full sweep')
        save_new(self.root/f'{phase}.metrics', report)
        print(phase, report['ops_s'], report['read'], report['mutate'], report['retries'])


if __name__ == '__main__':
    fleet = DenseFleet(Path.cwd())
    action = sys.argv[1]
    if action == 'seed':
        fleet.seed_dense()
    elif action == 'placement':
        fleet.qualify_dense()
    else:
        fleet.load(action)
