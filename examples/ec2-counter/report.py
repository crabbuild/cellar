# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Export only aggregate measurements and ordinal voter assignments."""
import json
from pathlib import Path
from fleet import read_json, require


def report(root, phase):
    metrics = read_json(root/f'{phase}.metrics')
    warm = read_json(root/f'{phase}-warm.metrics')
    placement = read_json(root/f'{phase}.placement')
    windows = placement['windows']
    checks = read_json(root/f'{phase}.verified')
    last = windows[-1]
    require(len(windows) == 3 and all(x['revision'] == last['revision'] and
            x['memberships'] == last['memberships'] for x in windows), 'unstable placement')
    voters = [sorted(int(key[:2], 16) for key in group) for group in last['memberships']]
    nodes = 10 if phase in ('out', 'diag10', 'balanced') else 5
    diagnostic = bool(placement.get('diagnostic'))
    require(diagnostic == (phase in ('diag5', 'diag10', 'return5', 'balanced')),
            'unexpected qualification mode')
    copies = [sum(i in group for group in voters) for i in range(1, nodes+1)]
    require(len(checks) == 60 and len(voters) == 10 and sum(copies) == 30
            and (phase == 'diag10' or all(v == 30//nodes for v in copies)),
            'incomplete voter checks or placement')
    if 'ingress_requests' in metrics:
        requests = metrics['ingress_requests']
        require(set(map(int, requests)) == set(range(1, nodes+1))
                and sum(requests.values()) == metrics['read']['count'] + metrics['mutate']['count'],
                'incomplete ingress counts')
    if not diagnostic:
        op = placement['operation']
        require(op['converged'] and op['phase'] == 'complete',
                'missing rooted placement proof')
        metrics['movements'] = op['admitted_movements']
        metrics['placement_seconds'] = round(placement['seconds'], 3)
        if phase in ('out', 'in'):
            previous = read_json(root/('base.metrics' if phase == 'out' else 'out.metrics'))
            prior = read_json(root/f'{phase}.before')
            require(len(prior) == 60 and all(row['value'] == previous['values'][row['cell']]
                                            for row in prior), 'incorrect pre-load ledger')
            metrics['pre_load_reads'] = len(prior)
    return dict(nodes=nodes, diagnostic=diagnostic, revision=last['revision'],
                copies=copies, voters=voters, verification_reads=len(checks),
                stable_windows=len(windows), warmup_mutations=warm['mutate']['count'],
                total_after=sum(metrics.pop('values')), **metrics)


if __name__ == '__main__':
    print(json.dumps([report(Path.cwd(), p) for p in ('base','out','in')], indent=2))
