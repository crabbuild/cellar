#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Check a concurrent Raft workload ledger against the reference model.

The serialized `raft_workload.reconcile` replay refuses overlapping per-cell
invocations and unresolved ambiguity. This checker accepts both. For each cell
it searches for one order of the recorded operations that respects ledger
real-time order and reproduces every acknowledged result:

* An acknowledged command takes effect exactly once between its first
  invocation and its first acknowledgement. Retries of one command identity
  and input are one command; every acknowledgement returns the same result.
* A command without an acknowledgement may take effect once at any later
  point, or never. A rejected command never takes effect.
* A linearizable read observes a state inside its own invocation window. An
  at-least read observes a state no older than its token and no newer than
  its completion. Any other read observes some prefix no newer than its
  completion.
* Every final replica observation equals the state after all acknowledged
  commands, with or without each unacknowledged one.

Ledger `order` is the happens-before clock: an invocation record is durable
before its request is sent and a completion record follows its response.
A passing result covers the recorded history only. It is not runtime evidence.
"""
import argparse
import collections
import json
from pathlib import Path

from raft_workload import input_digest, model

INFINITY = float('inf')
STRONG_READS = ('linearizable', 'owner')
SCOPE_FIELDS = ('cell', 'group', 'group_incarnation', 'incarnation')


class HistoryError(ValueError):
    """The ledger is malformed, inconclusive or has no valid order."""


def require(condition, message):
    if not condition:
        raise HistoryError(message)


def canonical(state):
    return json.dumps(state, sort_keys=True, separators=(',', ':'))


class Operation:
    __slots__ = ('kind', 'label', 'earliest', 'deadline', 'required', 'needs', 'excludes', 'input', 'expected')

    def __init__(self, kind, label, earliest, deadline, required, *, operation_input=None, expected=None):
        self.kind = kind
        self.label = label
        # Ledger order of the first invocation; -1 when no lower bound applies.
        self.earliest = earliest
        # Ledger order of the first acknowledgement.
        self.deadline = deadline
        self.required = required
        self.needs = 0
        self.excludes = 0
        self.input = operation_input
        self.expected = expected


def read_ledger(path):
    with open(path, encoding='utf-8') as stream:
        for number, line in enumerate(stream, 1):
            event = json.loads(line)
            require(isinstance(event, dict) and event.get('order') == number, 'ledger order gap')
            yield event


def collect(events):
    """Group raw events into per-cell command attempts and read completions."""
    cells = collections.defaultdict(lambda: {'attempts': {}, 'reads': [], 'scope': None})
    pending = {}
    last = 0
    for event in events:
        last = event['order']
        kind, cell = event['event'], event['cell']
        if kind == 'reject':
            continue
        if kind in ('seed_invoke', 'invoke'):
            key = ('seed', cell) if kind == 'seed_invoke' else ('offer', event['id'])
            require(key not in pending, 'duplicate invocation identity')
            require(input_digest(event['input']) == event['input_sha256'], 'invocation input differs from its digest')
            operation = 'command' if kind == 'seed_invoke' else event['operation']
            require(operation in ('command', 'query'), 'unknown operation')
            pending[key] = {'cell': cell, 'operation': operation, 'invoke': event, 'acknowledged': None, 'settled': None}
            if operation == 'command':
                identity = (event['command_id'], event['input_sha256'])
                cells[cell]['attempts'].setdefault(identity, []).append(pending[key])
            continue
        require(kind in ('seed_complete', 'complete', 'recovered'), 'unknown ledger event')
        key = ('seed', cell) if kind == 'seed_complete' else ('offer', event['id'])
        require(key in pending, 'completion without an invocation')
        attempt = pending[key]
        require(attempt['cell'] == cell, 'completion names another cell')
        require(not event.get('violation'), 'ledger records a client-observed violation')
        if kind == 'recovered':
            require(attempt['settled'] == 'ambiguous' and attempt['operation'] == 'command', 'unexpected recovery completion')
        else:
            require(attempt['settled'] is None, 'duplicate completion')
        if event.get('status') == 200:
            reply = event['response']
            scope = {field: reply[field] for field in SCOPE_FIELDS if field in reply}
            known = cells[cell]['scope']
            require(known is None or known == scope, 'acknowledgement from another history')
            cells[cell]['scope'] = scope
            attempt['settled'] = 'acknowledged'
            attempt['acknowledged'] = event
            if attempt['operation'] == 'query':
                cells[cell]['reads'].append(attempt)
        elif kind == 'seed_complete':
            raise HistoryError('seed was not acknowledged')
        elif kind == 'complete':
            outcome = event.get('outcome')
            require(outcome in ('ambiguous', 'rejected', 'failed'), 'unsuccessful response outcome mismatch')
            require(outcome != 'failed' or attempt['operation'] == 'query', 'a failed mutation is not a proven refusal')
            attempt['settled'] = 'ambiguous' if outcome == 'ambiguous' else 'refused'
    return cells, last


def build(cell, record, last, final_states, rejections_ambiguous):
    operations = []
    by_identity = collections.defaultdict(list)
    tokens = {}
    for (command_id, _), attempts in record['attempts'].items():
        acknowledgements = [a['acknowledged'] for a in attempts if a['acknowledged'] is not None]
        undecided = any(a['settled'] in (None, 'ambiguous') or (rejections_ambiguous and a['settled'] == 'refused')
                        for a in attempts)
        if not acknowledgements and not undecided:
            continue
        expected = None
        if acknowledgements:
            replies = [a['response'] for a in acknowledgements]
            expected = (canonical(replies[0]['state']), replies[0]['changed'])
            require(all((canonical(r['state']), r['changed']) == expected for r in replies),
                    f'cell {cell}: command {command_id} returned different results across retries')
        first = min(a['invoke']['order'] for a in attempts)
        deadline = min((a['order'] for a in acknowledgements), default=INFINITY)
        operation = Operation('command', f'command {command_id}', first, deadline, bool(acknowledgements),
                              operation_input=attempts[0]['invoke']['input'], expected=expected)
        by_identity[command_id].append(len(operations))
        for acknowledgement in acknowledgements:
            token = acknowledgement['response'].get('version_token')
            if token is not None:
                require(tokens.setdefault(token, len(operations)) == len(operations),
                        f'cell {cell}: version token reused across commands')
        operations.append(operation)
    # One identity has one receipt: at most one input may ever take effect.
    for indexes in by_identity.values():
        mask = sum(1 << index for index in indexes)
        for index in indexes:
            operations[index].excludes = mask & ~(1 << index)
    for attempt in record['reads']:
        invoke, complete = attempt['invoke'], attempt['acknowledged']
        consistency = invoke['input'].get('consistency')
        expected = canonical(complete['response']['state'])
        label = f"{consistency} read {invoke['id']}"
        if consistency in STRONG_READS:
            operations.append(Operation('read', label, invoke['order'], complete['order'], True, expected=expected))
            continue
        operation = Operation('read', label, -1, complete['order'], True, expected=expected)
        if consistency == 'at-least' and 'min_version' in invoke:
            require(invoke['min_version'] in tokens, f'cell {cell}: {label} names an unknown version token')
            operation.needs = 1 << tokens[invoke['min_version']]
        operations.append(operation)
    for name, state in final_states:
        operations.append(Operation('read', f'final state on {name}', last + 1, INFINITY, True, expected=canonical(state)))
    return operations


def search(cell, operations, budget):
    """Find one valid order by depth-first search over (placed set, state)."""
    count = len(operations)
    by_earliest = sorted(range(count), key=lambda index: operations[index].earliest)
    by_deadline = sorted((index for index in range(count) if operations[index].required),
                         key=lambda index: operations[index].deadline)
    required = sum(1 << index for index in by_deadline)
    seen = set()
    stack = [(0, None, None)]
    explored = 0
    best = (-1, 0)
    while stack:
        placed, state, key = stack.pop()
        if (placed, key) in seen:
            continue
        seen.add((placed, key))
        explored += 1
        require(explored <= budget, f'cell {cell}: search budget exhausted; the history is inconclusive')
        if placed & required == required:
            return explored
        done = bin(placed & required).count('1')
        if done > best[0]:
            best = (done, placed)
        # Nothing invoked after the next unplaced acknowledgement may precede it.
        bound = next(operations[index].deadline for index in by_deadline if not placed >> index & 1)
        successors = []
        for index in by_earliest:
            operation = operations[index]
            if operation.earliest >= bound:
                break
            if placed >> index & 1 or operation.needs & ~placed or operation.excludes & placed:
                continue
            if operation.kind == 'read':
                if key == operation.expected:
                    successors.append((operation.deadline, placed | 1 << index, state, key))
                continue
            try:
                following, changed = model(state, operation.input)
            except ValueError:
                continue
            following_key = canonical(following)
            if operation.expected is not None and operation.expected != (following_key, changed):
                continue
            successors.append((operation.deadline, placed | 1 << index, following, following_key))
        # Explore the most urgent acknowledgement first.
        successors.sort(key=lambda item: item[0], reverse=True)
        stack.extend(item[1:] for item in successors)
    blocked = next(operations[index] for index in by_deadline if not best[1] >> index & 1)
    raise HistoryError(f'cell {cell}: no valid order; the search could not place {blocked.label} '
                       f'after {best[0]} acknowledged operations')


def check(path, *, replicas=None, budget=2_000_000, rejections_ambiguous=False):
    """Return a summary, or raise HistoryError naming the first failing cell."""
    cells, last = collect(read_ledger(path))
    final = collections.defaultdict(list)
    for observed in replicas or ():
        require(observed['cell'] in cells, 'replica observation for a cell without history')
        final[observed['cell']].append((f"node {observed['node']}", observed['response']['state']))
    summary = {'cells': 0, 'commands': 0, 'unacknowledged_commands': 0, 'reads': 0, 'final_observations': 0, 'explored': 0}
    for cell in sorted(cells):
        operations = build(cell, cells[cell], last, final[cell], rejections_ambiguous)
        summary['explored'] += search(cell, operations, budget) if operations else 0
        summary['cells'] += 1
        summary['commands'] += sum(o.kind == 'command' and o.required for o in operations)
        summary['unacknowledged_commands'] += sum(o.kind == 'command' and not o.required for o in operations)
        summary['reads'] += len(cells[cell]['reads'])
        summary['final_observations'] += len(final[cell])
    return {'verified': True, 'scope': 'recorded per-cell operation history against the reference model', **summary}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('ledger', type=Path, help='operations.jsonl written by the workload runner')
    parser.add_argument('--replicas', type=Path, help='replicas.json with one final observation per replica')
    parser.add_argument('--budget', type=int, default=2_000_000, help='maximum search states per cell')
    parser.add_argument('--rejections-ambiguous', action='store_true',
                        help='let a rejected command take effect, for adapters whose refusals are not proofs')
    arguments = parser.parse_args()
    observed = json.loads(arguments.replicas.read_text()) if arguments.replicas else None
    print(json.dumps(check(arguments.ledger, replicas=observed, budget=arguments.budget,
                           rejections_ambiguous=arguments.rejections_ambiguous), indent=2))
