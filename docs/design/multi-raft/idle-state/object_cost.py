# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Offline S3 Standard planning examples. See object-store.md for assumptions.

>>> price(0, 1000, 1000)
Decimal('0.0054000')
>>> price(51201, 0, 0) - price(51200, 0, 0)
Decimal('0.0220000')
>>> price(512001, 0, 0) - price(512000, 0, 0)
Decimal('0.0210000')
>>> packs(3, 65537, 65536)  # groups of bytes cannot straddle cell boundaries
6
>>> price(0, -1, 0)
Traceback (most recent call last):
    ...
ValueError: usage must be finite and nonnegative
"""
import argparse
from decimal import Decimal


def price(gib_months, tier1, tier2):
    """Price one regional billing interval, assuming no other tier usage."""
    storage, writes, reads = map(Decimal, (gib_months, tier1, tier2))
    if any(not n.is_finite() or n < 0 for n in (storage, writes, reads)):
        raise ValueError('usage must be finite and nonnegative')
    return (min(storage, 51200) * Decimal('0.023')
            + max(0, min(storage, 512000) - 51200) * Decimal('0.022')
            + max(0, storage - 512000) * Decimal('0.021')
            + writes * Decimal('0.000005')
            + reads * Decimal('0.0000004'))


def packs(cells, cell_bytes, pack_bytes):
    return cells * ((cell_bytes + pack_bytes - 1) // pack_bytes)


def examples():
    cells, cell_bytes, group_size, hours = 1_000_000, 100_000_000, 200, 730
    gib = Decimal(cells * cell_bytes) / 2**30
    print(f'One logical copy per month  ${price(gib, 0, 0):,.2f}')
    for kib in (64, 1024, 4096):
        objects = packs(cells, cell_bytes, kib * 1024)
        print(f'One full pass, {kib:4} KiB, {objects:13,} PUT + GET pairs  '
              f'${price(0, objects, objects):,.2f}')
    for rate in (1, 60):
        writes = cells * hours * rate // 5
        print(f'{rate} ops/cell/hour, {writes:,} distinct tail entries per month  '
              f'${price(0, writes, writes):,.2f} for entry PUT + GET pairs')
    probes = (cells // group_size) * hours * 3600 // 2
    print(f'One GET/group every 2 seconds for a month  ${price(0, 0, probes):,.2f}')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Show examples or price a monthly usage sample.')
    parser.add_argument('--usage', nargs=3, metavar=('GIB_MONTHS', 'TIER1', 'TIER2'))
    args = parser.parse_args()
    if args.usage is None:
        examples()
    else:
        try:
            total = price(args.usage[0], int(args.usage[1]), int(args.usage[2]))
        except (ValueError, ArithmeticError) as error:
            parser.error(str(error))
        print(f'Storage and requests  ${total:,.2f} USD')
