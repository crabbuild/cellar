# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Count the S3 requests that reach a comparison's store, without a proxy hop.

A `tcpdump` sidecar shares the store container's network namespace and keeps
only TCP segments to port 9000 whose payload starts with an HTTP method. Each
request line becomes one `(unix ms, method, family)` sample; object keys are
reduced to a family and never retained.
"""
import bisect
import re

# Pinned so that the counting filter and output format cannot drift.
CAPTURE_IMAGE = 'nicolaka/netshoot@sha256:a20c2531bf35436ed3766cd6cfe89d352b050ccc4d7005ce6400adf97503da1b'
_OFFSET = 'tcp[((tcp[12:1] & 0xf0) >> 2):4]'
# First four payload bytes: "GET ", "PUT ", "HEAD", "POST", "DELE".
FILTER = 'tcp dst port 9000 and (' + ' or '.join(
    f'{_OFFSET} = {word}' for word in ('0x47455420', '0x50555420', '0x48454144', '0x504f5354', '0x44454c45')) + ')'
COMMAND = ['tcpdump', '-i', 'any', '-l', '-tt', '-nn', '-A', '-s', '256', '-B', '16384', FILTER]
_HEADER = re.compile(r'^(\d+\.\d+) \S+ +In +IP ')
_REQUEST = re.compile(r'(GET|PUT|HEAD|POST|DELETE) (/\S*) HTTP/1\.[01]')
_DROPPED = re.compile(r'^(\d+) packets dropped by kernel$', re.M)
# The same content-addressed page store backs every fleet table. The path
# identifies index traffic, but cannot identify the table that triggered it.
_ENDPOINT = re.compile(r'/raft/[^/]+/nodes/[^/]+/(pin|view)$')
_CATALOG = re.compile(r'/raft/[^/]+/fleet/(head|pin|objects/[^/]+)$')
_RANGES = re.compile(r'/namespaces/[^/]+/cell-groups/')
_FAMILIES = (('cell-group-archives/', 'archive'), ('/nodes/', 'leases'), ('cell-retirement', 'retirement'),
             ('/ltx/', 'ltx'), ('/cells/', 'cells'), ('/raft/', 'raft-directory'), ('/namespaces/', 'catalog'),
             ('/fleet/', 'fleet'))


def family(target):
    """Name the store area of one request target, or `list` for a bucket listing."""
    path, _, query = target.partition('?')
    # Check the scoped paths first. In particular, /nodes/ also occurs in
    # ordinary leases, and /raft/ covers both discovery and the fleet catalog.
    endpoint = _ENDPOINT.search(path)
    if endpoint:
        return 'storage-pin' if endpoint[1] == 'pin' else 'process-view'
    catalog = _CATALOG.search(path)
    if catalog:
        return 'fleet-index' if catalog[1].startswith('objects/') else 'fleet-' + catalog[1]
    if _RANGES.search(path):
        return 'group-ranges'
    for marker, name in _FAMILIES:
        if marker in path:
            return name
    return 'list' if 'list-type' in query or 'prefix=' in query else 'other'


def parse(stdout, stderr):
    """Return sorted request samples and the kernel drop count, which must be zero to count."""
    samples, stamp = [], None
    for line in stdout.splitlines():
        header = _HEADER.match(line)
        if header:
            stamp = float(header.group(1))
            continue
        found = _REQUEST.search(line)
        if found and stamp is not None:
            samples.append((round(stamp * 1000), found.group(1), family(found.group(2))))
            stamp = None
    dropped = _DROPPED.search(stderr)
    return sorted(samples), int(dropped.group(1)) if dropped else None


def window_counts(samples, started_ms, finished_ms, operations):
    """Requests between a window's boundaries, in total, per 1,000 operations and by method and family."""
    stamps = [sample[0] for sample in samples]
    inside = samples[bisect.bisect_left(stamps, started_ms):bisect.bisect_right(stamps, finished_ms)]
    by_kind = {}
    for _, method, area in inside:
        key = f'{method} {area}'
        by_kind[key] = by_kind.get(key, 0) + 1
    return {'requests': len(inside),
            'requests_per_1000_operations': 1000 * len(inside) / operations if operations else None,
            'by_method_family': dict(sorted(by_kind.items(), key=lambda item: (-item[1], item[0])))}
