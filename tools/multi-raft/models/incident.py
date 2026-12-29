#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Bounded model of failure admission, a second loss and same-slot escalation.

A is the subject of an immutable isolation intent. Two histories share its
disk and B's. Both start with ABC and can replace A with D. Losing B during
joint consensus leaves CD, enough for the new set alone. A permanent fence
covers both histories, so recovery must also cover both, in separate batches.
This models the proposed authority changes, not the current catalog code.
"""
from dataclasses import dataclass, replace
from enum import IntEnum

from scale_in_failures import check_graph


class Effect(IntEnum):
    NONE = 0
    SENT = 1
    APPLIED = 2  # the platform acted, but the receipt may have been lost
    PROVEN = 3


class Move(IntEnum):
    OLD = 0
    LEARNER = 1
    JOINT = 2
    FINAL = 3


@dataclass(frozen=True)
class Cut:
    owner: str = 'repair'
    first: Effect = Effect.SENT
    second: str = 'up'
    moves: tuple = (Move.OLD, Move.OLD)
    holds: bool = False
    approved: bool = False
    fence: Effect = Effect.NONE
    published: int = 0
    activated: int = 0
    charged: bool = True
    fresh: bool = False
    terminal: bool = False


def majority(move, second):
    live = set('BCD') if second == 'up' else set('CD')
    old, new = set('ABC'), set('BCD')
    sets = [old] if move < Move.JOINT else [new] if move == Move.FINAL else [old, new]
    return all(len(live & voters) >= 2 for voters in sets)


def covered(c):
    if c.owner == 'incident' or c.fence:
        return c.activated == len(c.moves)
    return all(move == Move.FINAL for move in c.moves)


def invariant(c):
    if c.owner == 'empty' and not c.terminal:
        return 'unowned obligations'
    if not c.terminal and not c.charged:
        return 'lost reservation'
    if c.first != Effect.PROVEN and any(c.moves):
        return 'unproven isolation'
    if c.fence and not ((c.owner == 'incident' or c.terminal) and c.first == Effect.PROVEN
                        and c.holds and c.approved):
        return 'unauthorized fence'
    if c.published and c.fence != Effect.PROVEN:
        return 'unproven permanent fence'
    if not 0 <= c.activated <= c.published <= min(len(c.moves), c.activated + 1):
        return 'incorrect batch cursor'
    if c.terminal and (not c.fresh or not covered(c) or c.charged):
        return 'incomplete settlement'


def edges(c, fault):
    if c.terminal:
        return
    if c.fresh:
        # A takeover or elapsed deadline invalidates volatile observations.
        yield 'lose proof', replace(c, fresh=False)
    if c.first < Effect.PROVEN:
        yield 'advance isolation by exact ID', replace(c, first=Effect(c.first + 1))
        if fault == 'timeout-release':
            yield 'expire isolation', replace(c, owner='empty')
    if c.owner == 'repair':
        if c.second == 'up':
            for loss in ('temporary', 'permanent'):
                yield 'lose B ' + loss, replace(c, second=loss, fresh=False)
        if c.second == 'temporary':
            yield 'return original B', replace(c, second='up', fresh=False)
        if c.first == Effect.PROVEN or fault == 'assume-isolated':
            for i, move in enumerate(c.moves):
                if move == Move.FINAL:
                    continue
                electorate = Move.FINAL if fault == 'new-only' and move == Move.JOINT else move
                if not majority(electorate, c.second):
                    continue
                moves = list(c.moves)
                moves[i] = Move(move + 1)
                yield f'advance {i}', replace(c, moves=tuple(moves), fresh=False)
        if c.second == 'permanent' and not covered(c) and fault != 'empty-only':
            # A single checked catalog mutation preserves the existing intent,
            # pending effects, membership phases and resource reservation.
            yield 'escalate in place', replace(c, owner='incident', fresh=False,
                                               charged=fault != 'forget-charge')
    if c.owner == 'incident':
        if not c.holds:
            yield 'hold both archive winners', replace(c, holds=True)
        elif not c.approved:
            yield 'approve exact cuts and reserve targets', replace(c, approved=True)
        if c.first == Effect.PROVEN and c.fence == Effect.NONE and (c.approved or fault == 'skip-review'):
            yield 'dispatch permanent fence', replace(c, fence=Effect.SENT)
        if c.fence in (Effect.SENT, Effect.APPLIED):
            yield 'advance fence by exact ID', replace(c, fence=Effect(c.fence + 1))
        if c.fence == Effect.PROVEN or (fault == 'assume-fenced' and c.fence == Effect.APPLIED):
            if c.published < len(c.moves) and (c.activated == c.published or fault == 'skip-activation'):
                yield 'publish next root', replace(c, published=c.published + 1)
            if c.activated < c.published:
                yield 'prove new majority', replace(c, activated=c.activated + 1)
                if fault == 'release-child':
                    yield 'child releases parent', replace(c, owner='empty')
    if covered(c):
        if not c.fresh:
            yield 'verify terminal inventory', replace(c, fresh=True)
        if c.fresh or fault == 'skip-proof':
            yield 'settle and release', replace(c, owner='empty', terminal=True, charged=False)


def checked_edges(c, fault):
    for action, result in edges(c, fault):
        # This is a transition property. A failure after a legal commit can
        # produce the same final membership as an unsafe vote during a loss.
        for old, new in zip(c.moves, result.moves):
            if new != old and not majority(old, c.second):
                raise AssertionError(('unsafe joint vote', c, action))
        yield action, result


def explore(fault=None):
    return check_graph(Cut(), invariant, lambda c: checked_edges(c, fault), lambda c: c.terminal)


if __name__ == '__main__':
    error, count = explore()
    assert error is None, (error, count)
    print(count, 'safe incident cuts with a path to settlement')
    for bug, expected in [
        ('timeout-release', 'unowned obligations'),
        ('forget-charge', 'lost reservation'),
        ('assume-isolated', 'unproven isolation'),
        ('skip-review', 'unauthorized fence'),
        ('assume-fenced', 'unproven permanent fence'),
        ('skip-activation', 'incorrect batch cursor'),
        ('release-child', 'unowned obligations'),
        ('skip-proof', 'incomplete settlement'),
    ]:
        error, trace = explore(bug)
        assert error == expected, (bug, error, trace)
        print(bug, 'caught after', len(trace), 'transitions')
    for bug, expected in [('empty-only', 'no path to completion'), ('new-only', 'unsafe joint vote')]:
        try:
            explore(bug)
        except AssertionError as error:
            assert expected in str(error), error
            print(bug, 'caught:', expected)
        else:
            raise AssertionError(f'undetected fault: {bug}')
