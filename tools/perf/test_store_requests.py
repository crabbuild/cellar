# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import unittest

from store_requests import FILTER, family, parse, window_counts

CAPTURE = '''tcpdump: data link type LINUX_SLL2
1798072574.955560 eth0  In  IP 172.29.182.11.40364 > 172.29.182.2.9000: Flags [P.], seq 1:86, length 85
E.....@.@..m..........#(.Y.5.1......X......
.n...u..GET /pc-1-sql/cell-group-archives/g/entries/7 HTTP/1.1
Host: rustfs:9000
1798072575.127867 eth0  In  IP 172.29.182.12.40374 > 172.29.182.2.9000: Flags [P.], seq 1:86, length 85
.n...u.gPUT /pc-1-sql/nodes/raft-node2.json HTTP/1.1
1798072575.200000 eth0  In  IP 172.29.182.12.40374 > 172.29.182.2.9000: Flags [P.], seq 86:300, length 214
PUT body that only looks like a request
1798072576.000001 eth0  In  IP 172.29.182.13.40376 > 172.29.182.2.9000: Flags [P.], seq 1:86, length 85
.n.Z.u..GET /pc-1-sql?list-type=2&prefix=cells%2F HTTP/1.1
4 packets captured
4 packets received by filter
0 packets dropped by kernel
'''


class StoreRequestTests(unittest.TestCase):
    def test_one_sample_per_request_line_with_a_family_and_no_key(self):
        samples, dropped = parse(CAPTURE, CAPTURE)
        self.assertEqual(dropped, 0)
        self.assertEqual(samples, [(1798072574956, 'GET', 'archive'), (1798072575128, 'PUT', 'leases'),
                                   (1798072576000, 'GET', 'list')])

    def test_missing_or_nonzero_drop_report_is_visible(self):
        self.assertIsNone(parse(CAPTURE, 'tcpdump: listening on any')[1])
        self.assertEqual(parse('', '3 packets dropped by kernel\n')[1], 3)

    def test_managed_discovery_reads_are_separate_from_leases(self):
        for key, expected in [
            ('raft/c/nodes/n/pin', 'storage-pin'),
            ('raft/c/nodes/n/view', 'process-view'),
            ('raft/c/fleet/head', 'fleet-head'),
            ('raft/c/fleet/pin', 'fleet-pin'),
            ('raft/c/fleet/objects/hash', 'fleet-index'),
            ('namespaces/ns/cell-groups/head', 'group-ranges'),
            ('raft/c/ns/cell-group-archives/domain/history', 'archive'),
            ('nodes/n.json', 'leases'),
        ]:
            with self.subTest(key=key):
                path = '/b/tenant/' + key + '?versionId=unreported'
                capture = CAPTURE.replace('/pc-1-sql/cell-group-archives/g/entries/7', path)
                samples, _ = parse(capture, capture)
                self.assertEqual(samples[0], (1798072574956, 'GET', expected))
        self.assertEqual(family('/b?list-type=2&prefix=raft/c/nodes/n/view'), 'list')

    def test_window_counts_include_both_boundaries_and_scale_per_operation(self):
        samples, _ = parse(CAPTURE, CAPTURE)
        counts = window_counts(samples, 1798072574956, 1798072575128, 500)
        self.assertEqual(counts['requests'], 2)
        self.assertEqual(counts['requests_per_1000_operations'], 4)
        self.assertEqual(counts['by_method_family'], {'GET archive': 1, 'PUT leases': 1})
        self.assertIsNone(window_counts(samples, 0, 1, 0)['requests_per_1000_operations'])

    def test_families_and_filter(self):
        self.assertEqual(family('/b/cells/x/ltx/1'), 'ltx')
        self.assertEqual(family('/b/raft/n/nodes/1'), 'leases')
        self.assertEqual(family('/b/cell-retirement/x'), 'retirement')
        self.assertEqual(family('/b/unknown'), 'other')
        self.assertTrue(FILTER.startswith('tcp dst port 9000 and ('))


if __name__ == '__main__':
    unittest.main()
