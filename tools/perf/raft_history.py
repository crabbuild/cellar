# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Exact indexes for independent, offline verification of long ledgers."""
from contextlib import closing, contextmanager
from pathlib import Path
import sqlite3
import tempfile


class ScratchIndex:
    def __init__(self, db, name):
        self.db = db
        self.name = name
        db.execute(f'CREATE TABLE {name} (key PRIMARY KEY, value) WITHOUT ROWID')

    def get(self, key):
        row = self.db.execute(f'SELECT value FROM {self.name} WHERE key=?', (key,)).fetchone()
        return row[0] if row else None

    def setdefault(self, key, value):
        result = self.db.execute(f'INSERT INTO {self.name} VALUES (?, ?) ON CONFLICT(key) DO NOTHING',
                                 (key, value))
        return value if result.rowcount else self.get(key)


@contextmanager
def indexes(path, sustained):
    # Scratch lives beside the raw ledger, never in a server data directory.
    # One transaction is discarded on close, including on a failed check.
    if not sustained:
        yield {}, {}, {}
        return
    with tempfile.TemporaryDirectory(dir=Path(path).parent) as root:
        with closing(sqlite3.connect(Path(root) / 'history.sqlite')) as db:
            db.execute('PRAGMA cache_size=-16384')
            yield tuple(ScratchIndex(db, name) for name in ('offers', 'tokens', 'prefixes'))


def record_offer(offers, identity):
    if not isinstance(identity, str) or not identity:
        raise ValueError('invalid offered identity')
    if offers.get(identity) is not None:
        raise ValueError('duplicate offered identity')
    offers.setdefault(identity, 1)
