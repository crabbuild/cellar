# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Closed-loop RF3 counter benchmark with a single writer per persistent cell."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, wait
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


def run(fleet, phase, seconds, expected, memberships, ingress=None, *,
        read_only=False, failure_path=None, pair_interval_s=0, workers=20, first_cell=0):
    require(math.isfinite(pair_interval_s) and pair_interval_s >= 0, 'invalid pacing')
    total = fleet.layout.total
    require(len(expected) == total and 0 <= first_cell < total, 'invalid cell range or ledger')
    require(1 <= workers <= 20, 'invalid worker count')
    workers = min(total-first_cell, workers)
    gate = threading.Barrier(workers+1)
    deadline = threading.Event()
    start = None
    stop = threading.Event()
    # Each worker owns every Nth cell and its command sequence. Read the
    # ledger only after joining all workers.
    calls = [0] * total
    acknowledged = list(expected)
    unresolved = [None] * total

    def worker(lane):
        connections = {}
        try:
            return run_lane(lane, connections)
        except Exception:
            stop.set()
            if not deadline.is_set():
                gate.abort()
            raise
        finally:
            for conn in connections.values():
                conn.close()

    def run_lane(lane, connections):
        requests = Counter()
        counts = Counter()
        samples = {'read': [], 'mutate': []}

        def operation(cell, write, seq):
            voters = sorted(int(key[:2], 16) for key in memberships[fleet.layout.assignment[cell]])
            require(len(set(voters)) == 3, 'missing voter')
            targets = voters if ingress is None else ingress
            path = f'/counters/{cell}'
            headers = {'Authorization': 'Bearer '+fleet.token}
            if write:
                client = hashlib.sha256(f"{fleet.policy['owner']}:{phase}:{cell}".encode()).hexdigest()[:32]
                path += '?delta=1'
                headers.update({'x-command-id': f'{client}:{seq}', 'x-write-durability': 'quorum',
                                'x-retry-until-ms': str(int(time.time()*1000)+300000)})
            else:
                headers['x-read-consistency'] = 'linearizable'
            began = time.perf_counter_ns()
            attempts = []
            for attempt in range(6):
                n = targets[(cell+seq+attempt+int(write)) % len(targets)]
                if n not in connections:
                    connections[n] = http.client.HTTPConnection(fleet.hosts[n]['ip'], 8082, timeout=7)
                conn = connections[n]
                try:
                    conn.request('POST' if write else 'GET', path, headers=headers)
                    resp = conn.getresponse()
                    data = resp.read()
                except (OSError, http.client.HTTPException):
                    conn.close()
                    counts['transport'] += 1
                    attempts.append(dict(node=n, outcome='transport'))
                else:
                    if resp.status == 200:
                        received = time.perf_counter_ns()
                        result = json.loads(data)
                        require(result['cell'] == f'Counter:{cell}' and
                                result['group'] == fleet.layout.group(cell)['group'] and
                                result['value'] == acknowledged[cell]+int(write), f'incorrect result for cell {cell}')
                        if write:
                            require(result['durability'] == 'quorum', 'wrong durability')
                        if seq:
                            requests[n] += 1
                        return received-began
                    require(resp.status in (429, 503, 504), f'cell {cell} HTTP {resp.status}')
                    counts[f'http_{resp.status}'] += 1
                    cause = ' Overloaded' if b'Overloaded' in data else ''
                    attempts.append(dict(node=n, outcome=f'HTTP {resp.status}{cause}'))
                # Retry the same bytes, command, and retry horizon, including
                # ambiguous transport failures. Include waiting in the latency.
                if attempt < 5:
                    time.sleep(.01*(attempt+1))
            stop.set()
            kind = 'mutation' if write else 'read'
            record = dict(cell=cell, operation=kind, sequence=seq, attempts=attempts)
            if write:
                record.update(command_id=headers['x-command-id'],
                              retry_until_ms=int(headers['x-retry-until-ms']))
            unresolved[cell] = record
            failures = Counter(item['outcome'] for item in attempts)
            raise RuntimeError(f'cell {cell} {kind} seq {seq} unresolved {dict(failures)}')

        cell = first_cell+lane
        operation(cell, False, 0)
        gate.wait(timeout=60)
        require(deadline.wait(timeout=5), 'missing synchronized start')
        end = math.inf if seconds is None else start + seconds
        while not stop.is_set() and time.perf_counter() < end:
            if pair_interval_s:
                next_pair = min(end, time.perf_counter() + pair_interval_s)
            calls[cell] += 1
            seq = calls[cell]
            if not read_only:
                samples['mutate'].append(operation(cell, True, seq))
                acknowledged[cell] += 1
            samples['read'].append(operation(cell, False, seq))
            cell += workers
            if cell >= total:
                if seconds is None:
                    break
                cell = first_cell+lane
            if pair_interval_s:
                # No catch-up burst after a slow pair. Waiting counts against
                # throughput but stays outside individual operation latencies.
                stop.wait(max(0, next_pair-time.perf_counter()))
        finished = time.perf_counter()
        return samples, counts, finished, requests

    with ThreadPoolExecutor(max_workers=workers) as pool:
        jobs = [pool.submit(worker, i) for i in range(workers)]
        try:
            gate.wait(timeout=60)
        except threading.BrokenBarrierError:
            # A worker may still be closing sockets after aborting the gate.
            # Join before selecting the original error over a broken barrier.
            stop.set()
            deadline.set()
        else:
            cpu = time.process_time()
            start = time.perf_counter()
            deadline.set()
            wait(jobs)
            cpu = time.process_time()-cpu
    failed = [item for item in unresolved if item is not None]
    if failed and failure_path is not None:
        save_new(failure_path, dict(phase=phase, acknowledged=acknowledged, unresolved=failed))
    if stop.is_set():
        for job in jobs:
            error = job.exception()
            if error is not None and not isinstance(error, threading.BrokenBarrierError):
                job.result()
        raise threading.BrokenBarrierError
    results = [job.result() for job in jobs]
    elapsed = max(x[2] for x in results)-start
    metrics = {op: summarize([ns for x in results for ns in x[0][op]], elapsed)
               for op in (['read'] if read_only else ['read', 'mutate'])}
    return dict(phase=phase, elapsed_s=round(elapsed, 3), cpu_cores=round(cpu/elapsed, 3),
                ingress_requests=dict(sum((x[3] for x in results), Counter())),
                retries=dict(sum((x[1] for x in results), Counter())),
                ops_s=round(sum(x['count'] for x in metrics.values())/elapsed, 2),
                values=acknowledged, touched_cells=sum(n > 0 for n in calls), workers=workers,
                first_cell=first_cell, **metrics)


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
        report = run(fleet, label, duration, expected, members, ingress,
                     failure_path=root/f'{label}.unresolved')
        expected = report['values']
        save_new(root/f'{label}.metrics', report)
        print(json.dumps(report), flush=True)


if __name__ == '__main__':
    main(sys.argv[1])
