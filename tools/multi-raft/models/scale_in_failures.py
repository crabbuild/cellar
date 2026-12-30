# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Finite transition system for two RF3 moves, one departure, two shards.

A step denotes a linearization point. Dropped replies, duplicate delivery and
a crash that preserves durable state stutter. A restart discards local proof.
The two groups share a target and compete for its last staging slot. Model
broken guards too, to check that invariants actually detect their removal.
"""
from collections import deque
from dataclasses import dataclass, replace
from enum import IntEnum


class Move(IntEnum):
    OLD = 0
    RESERVED = 1
    LEARNER = 2
    CAUGHT_UP = 3
    JOINT = 4
    FINAL = 5
    SETTLED = 6


class Host(IntEnum):
    ACTIVE = 0
    DRAINING = 1
    FENCED = 2
    STOP_SENT = 3
    JOINED = 4
    REMOVED = 5
    RETIRED = 6


@dataclass(frozen=True)
class Cut:
    shards: tuple = (Move.OLD, Move.OLD)
    host: Host = Host.ACTIVE
    excluded: bool = False
    # Pending, bound or fenced authority issued before exclusion.
    dependency: str = 'absent'
    verified: int = 0
    epoch: int = 0
    proof_epoch: int = 0
    failed: int = -1
    stopped_boot: int = 0
    external_drain: bool = False


def debit(m):
    return 0 if m == Move.OLD else 1 if m == Move.SETTLED else 2


def quorum(move, failed):
    old, new = {0, 1, 2}, {1, 2, 3}
    sets = [old] if move < Move.JOINT else [new] if move > Move.JOINT else [old, new]
    return all(len(voters - {failed}) >= 2 for voters in sets)


def invariant(c, capacity):
    if sum(map(debit, c.shards)) > capacity:
        return 'overcommit'
    if c.host >= Host.FENCED:
        if not c.excluded or not c.external_drain or c.dependency in ('pending', 'bound'):
            return 'live obligation'
        if any(m != Move.SETTLED for m in c.shards):
            return 'unfinished membership'
    if c.host >= Host.JOINED and c.stopped_boot != 1:
        return 'missing exact closure'
    if c.host in (Host.FENCED, Host.REMOVED) and c.proof_epoch != c.epoch:
        return 'stale cut'
    if not all(quorum(m, c.failed) for m in c.shards):
        return 'lost quorum'
    return None


def edges(c, capacity, fault):
    if c.host == Host.RETIRED:
        return
    if c.failed == -1:
        for node in range(4):
            yield f'lose {node}', replace(c, failed=node)
    else:
        yield 'intact return', replace(c, failed=-1)
    if not c.excluded:
        if c.dependency == 'absent':
            yield 'admit permit', replace(c, dependency='pending')
        yield 'exclude', replace(c, excluded=True)
        return
    if c.dependency == 'pending':
        yield 'late delivery', replace(c, dependency='bound')
        yield 'revoke', replace(c, dependency='fenced')
    if c.dependency == 'bound':
        yield 'release', replace(c, dependency='fenced')
    if not c.external_drain:
        yield 'drain ingress', replace(c, external_drain=True)
    if c.host == Host.ACTIVE:
        for i, move in enumerate(c.shards):
            if move == Move.SETTLED or c.failed != -1:
                continue
            after = list(c.shards)
            after[i] = Move(move + 1)
            if sum(map(debit, after)) <= capacity or fault == 'local-only':
                yield f'shard {i} {after[i].name}', replace(c, shards=tuple(after))
        if all(m == Move.SETTLED for m in c.shards):
            yield 'exclude child', replace(c, host=Host.DRAINING)
    if c.host in (Host.DRAINING, Host.JOINED):
        if c.verified:
            yield 'restart', replace(c, verified=0)
        if c.epoch == 0:
            yield 'root changes', replace(c, epoch=1)
        if c.failed != -1 or not c.external_drain:
            return
        if c.dependency == 'bound' or (c.dependency == 'pending' and fault != 'ignore-permit'):
            return
        if c.verified and c.epoch != c.proof_epoch and fault != 'stale':
            return
        if c.verified < 2:
            yield 'verify shard', replace(c, verified=c.verified + 1,
                                          proof_epoch=c.epoch if not c.verified else c.proof_epoch)
        else:
            yield 'commit cut', replace(c, host=Host(c.host + 1), verified=0)
    if c.host == Host.FENCED:
        yield 'dispatch', replace(c, host=Host.STOP_SENT)
    if c.host == Host.STOP_SENT:
        if c.failed == 0 and fault == 'silence':
            yield 'assume closure', replace(c, host=Host.JOINED)
        if c.failed != 0:
            yield 'signed closure', replace(c, host=Host.JOINED, stopped_boot=1)
    if c.host == Host.REMOVED:
        yield 'confirm instance', replace(c, host=Host.RETIRED)


@dataclass(frozen=True)
class Admission:
    """One permanent transaction ID. Retries read the recorded decision."""
    group: str = 'absent'
    host: str = 'absent'
    decision: str = 'unknown'


@dataclass(frozen=True)
class PartitionCut:
    # Two independent group partitions compete for a single host slot.
    admissions: tuple = (Admission(), Admission())
    excluded: bool = False
    retired: bool = False
    decision_unavailable: bool = False


def transaction_error(c):
    committed = 0
    charges = 0
    for tx in c.admissions:
        if tx.decision == 'commit':
            committed += 1
            if tx.host not in ('prepared', 'applied') or tx.group not in ('prepared', 'applied'):
                return 'unbacked decision'
        elif 'applied' in (tx.host, tx.group):
            return 'uncommitted effect'
        charges += tx.host in ('prepared', 'applied')
    if committed > 1 or charges > 1:
        return 'double charge'
    if c.retired and charges:
        return 'phantom reference'
    return None


def transaction_edges(c, fault):
    # Lost replies, duplicate prepares and repeated decision lookups leave
    # durable state unchanged. An outage can begin after any durable write.
    yield 'decision reachability', replace(c, decision_unavailable=not c.decision_unavailable)
    if not c.excluded:
        yield 'publish exclusion', replace(c, excluded=True)
    busy = any(t.host in ('prepared', 'applied') for t in c.admissions)
    if c.excluded and not c.retired and not busy:
        yield 'retire empty host', replace(c, retired=True)
    for i, tx in enumerate(c.admissions):
        def change(**fields):
            values = list(c.admissions)
            values[i] = replace(tx, **fields)
            return replace(c, admissions=tuple(values))

        if c.decision_unavailable:
            if tx.host == 'prepared' and fault == 'timeout-unlock':
                yield f'{i} release on timeout', change(host='absent')
            continue
        if tx.decision == 'unknown':
            yield f'{i} cancel', change(decision='abort')
            if tx.group == 'absent':
                yield f'{i} prepare group', change(group='prepared')
            if (tx.host == 'absent' and (not busy or fault == 'ignore-charge')
                    and (not c.excluded or fault == 'old-generation')):
                yield f'{i} prepare host', change(host='prepared')
            if tx.group == 'prepared' and tx.host == 'prepared':
                yield f'{i} decide commit', change(decision='commit')
            if tx.group == 'prepared' and fault == 'early-effect':
                yield f'{i} publish early', change(group='applied')
        else:
            # A durable commit wins against cancellation. Resolve each
            # participant independently, even after the exclusion barrier.
            result = 'applied' if tx.decision == 'commit' else 'released'
            for participant in ('group', 'host'):
                if getattr(tx, participant) == 'prepared':
                    yield f'{i} resolve {participant}', change(**{participant: result})


def settled(c):
    return not c.decision_unavailable and all(
        tx.decision != 'unknown' and 'prepared' not in (tx.host, tx.group) for tx in c.admissions)


def check_graph(initial, invariant, edges, finished):
    queue = deque([initial])
    parent = {initial: None}
    predecessors = {}
    complete = set()
    while queue:
        state = queue.popleft()
        error = invariant(state)
        if error:
            trace = []
            while parent[state]:
                state, action = parent[state]
                trace.append(action)
            return error, trace[::-1]
        if finished(state):
            complete.add(state)
        for action, result in edges(state):
            predecessors.setdefault(result, set()).add(state)
            if result not in parent:
                parent[result] = state, action
                queue.append(result)
    # Existential progress after failures stop, peers return and evidence renews.
    queue.extend(complete)
    while queue:
        for state in predecessors.get(queue.popleft(), ()):
            if state not in complete:
                complete.add(state)
                queue.append(state)
    assert complete == parent.keys(), 'a reachable cut has no path to completion'
    return None, len(parent)


def explore(capacity, fault=None):
    return check_graph(Cut(), lambda c: invariant(c, capacity),
                       lambda c: edges(c, capacity, fault), lambda c: c.host == Host.RETIRED)


def transactions(fault=None):
    return check_graph(PartitionCut(), transaction_error, lambda c: transaction_edges(c, fault), settled)


if __name__ == '__main__':
    for limit in (3, 4):
        error, states = explore(limit)
        assert error is None, (error, states)
        print(limit, 'slots:', states, 'safe reachable states with a completion path')
    for bug, expected in [('local-only', 'overcommit'), ('ignore-permit', 'live obligation'),
                          ('stale', 'stale cut'), ('silence', 'missing exact closure')]:
        error, trace = explore(3, bug)
        assert error == expected, (bug, error, trace)
        print(bug, 'caught after', len(trace), 'transitions')
    error, states = transactions()
    assert error is None, (error, states)
    print(states, 'safe transaction cuts with a path to resolution')
    for bug, expected in [('timeout-unlock', 'unbacked decision'), ('ignore-charge', 'double charge'),
                          ('early-effect', 'uncommitted effect'), ('old-generation', 'phantom reference')]:
        error, trace = transactions(bug)
        assert error == expected, (bug, error, trace)
        print(bug, 'caught after', len(trace), 'transitions')
