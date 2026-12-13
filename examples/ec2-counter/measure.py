# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"""Closed-loop RF3 counter benchmark with a single writer per persistent cell."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import hashlib
import http.client
import json
import math
from pathlib import Path
import sys
import threading
import time

from fleet import Fleet, read_json, require, save_new
from verify import check_values


def summarize(samples, seconds):
    values = sorted(samples)
    require(values and seconds > 0, 'missing performance observations')
    return dict(count=len(values), ops_s=round(len(values)/seconds, 2),
                **{f'p{p}_ms': round(values[math.ceil(len(values)*p/100)-1]/1e6, 3)
                   for p in [50, 95, 99]})


def run(fleet, phase, seconds, expected, memberships, ingress=None, *, read_only=False):
    total = fleet.layout.total
    gate = threading.Barrier(total+1)
    deadline = threading.Event()
    start = None

    def worker(cell):
        voters = sorted(int(key[:2], 16) for key in memberships[fleet.layout.assignment[cell]])
        require(len(set(voters)) == 3, 'missing voter')
        targets = voters if ingress is None else ingress
        requests = Counter()
        connections = {n: http.client.HTTPConnection(fleet.hosts[n]['ip'], 8082, timeout=7)
                       for n in targets}
        client = hashlib.sha256(f"{fleet.policy['owner']}:{phase}:{cell}".encode()).hexdigest()[:32]
        counts = Counter()
        samples = {'read': [], 'mutate': []}
        value = expected[cell]

        def operation(write, seq):
            path = f'/counters/{cell}'
            headers = {'Authorization': 'Bearer '+fleet.token}
            if write:
                path += '?delta=1'
                headers.update({'x-command-id': f'{client}:{seq}', 'x-write-durability': 'quorum',
                                'x-retry-until-ms': str(int(time.time()*1000)+300000)})
            else:
                headers['x-read-consistency'] = 'linearizable'
            began = time.perf_counter_ns()
            failures = Counter()
            for attempt in range(6):
                n = targets[(cell+seq+attempt+int(write)) % len(targets)]
                conn = connections[n]
                try:
                    conn.request('POST' if write else 'GET', path, headers=headers)
                    resp = conn.getresponse()
                    data = resp.read()
                except (OSError, http.client.HTTPException):
                    conn.close()
                    counts['transport'] += 1
                    failures['transport'] += 1
                else:
                    if resp.status == 200:
                        received = time.perf_counter_ns()
                        result = json.loads(data)
                        require(result['cell'] == f'Counter:{cell}' and
                                result['group'] == fleet.layout.group(cell)['group'] and
                                result['value'] == value+int(write), f'incorrect result for cell {cell}')
                        if write:
                            require(result['durability'] == 'quorum', 'wrong durability')
                        if seq:
                            requests[n] += 1
                        return received-began
                    require(resp.status in (429, 503, 504), f'cell {cell} HTTP {resp.status}')
                    counts[f'http_{resp.status}'] += 1
                    cause = ' Overloaded' if b'Overloaded' in data else ''
                    failures[f'HTTP {resp.status}{cause}'] += 1
                # Retry the same bytes, command, and retry horizon, including
                # ambiguous transport failures. Include waiting in the latency.
                time.sleep(.01*(attempt+1))
            kind = 'mutation' if write else 'read'
            raise RuntimeError(f'cell {cell} {kind} seq {seq} unresolved {dict(failures)}')

        try:
            operation(False, 0)
            gate.wait(timeout=60)
            deadline.wait(timeout=5)
            seq = 0
            while time.perf_counter() < start + seconds:
                seq += 1
                if not read_only:
                    samples['mutate'].append(operation(True, seq))
                    value += 1
                samples['read'].append(operation(False, seq))
            finished = time.perf_counter()
            return samples, counts, value, finished, requests
        except Exception:
            gate.abort()
            raise
        finally:
            for conn in connections.values():
                conn.close()

    with ThreadPoolExecutor(max_workers=total) as pool:
        jobs = [pool.submit(worker, i) for i in range(total)]
        try:
            gate.wait(timeout=60)
        except threading.BrokenBarrierError:
            for job in jobs:
                if job.done() and job.exception() and not isinstance(job.exception(), threading.BrokenBarrierError):
                    job.result()
            raise
        cpu = time.process_time()
        start = time.perf_counter()
        deadline.set()
        results = [job.result() for job in jobs]
        cpu = time.process_time()-cpu
    elapsed = max(x[3] for x in results)-start
    metrics = {op: summarize([ns for x in results for ns in x[0][op]], elapsed)
               for op in (['read'] if read_only else ['read', 'mutate'])}
    return dict(phase=phase, elapsed_s=round(elapsed, 3), cpu_cores=round(cpu/elapsed, 3),
                ingress_requests=dict(sum((x[4] for x in results), Counter())),
                retries=dict(sum((x[1] for x in results), Counter())),
                ops_s=round(sum(x['count'] for x in metrics.values())/elapsed, 2),
                values=[x[2] for x in results], **metrics)


def main(phase):
    root = Path.cwd()
    fleet = Fleet(root)
    prior = {'base': None, 'out': 'base', 'in': 'out'}[phase]
    benchmark(root, fleet, phase, prior)


def benchmark(root, fleet, phase, prior, ingress=None):
    expected = read_json(root/f'{prior}.metrics')['values'] if prior else [0]*fleet.layout.total
    placement = read_json(root/f'{phase}.placement')
    members = placement['windows'][-1]['memberships']
    if phase in ('out', 'in'):
        require(not placement.get('diagnostic') and placement['operation']['converged'],
                'redistribution requires a completed placement')
        check_values(fleet, members, expected, root/f'{phase}.before')
    for label, duration in [(phase+'-warm', 10), (phase, 60)]:
        save_new(root/f'{label}.started', dict(expected=expected, seconds=duration))
        report = run(fleet, label, duration, expected, members, ingress)
        expected = report['values']
        save_new(root/f'{label}.metrics', report)
        print(json.dumps(report), flush=True)


if __name__ == '__main__':
    main(sys.argv[1])
