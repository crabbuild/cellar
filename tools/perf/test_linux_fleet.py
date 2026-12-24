# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

from collections import Counter
from copy import deepcopy
import hashlib
from pathlib import Path
import struct
import tempfile
import unittest

from fleet_witness import read_wal
from linux_fleet import NODES, audit, check_rows
from linux_hosts import validate, verify_hosts


def state():
    sources = {key: dict(released_outputs=0, refused_outputs=0, rejected=0, accepted=0)
               for key in ("fleet", "bucket", "unknown")}
    owner = dict(eligible=2, installed=2, target=2, mode="fleet", assignment_changes=1, epoch=2)
    return dict(durability=dict(authoritative=True, lease_ttl_ms=5000, sampled_ms=1, generation="a",
                                owner=owner, decisions=dict(default=sources)),
                output_proofs=dict(started=0, errors=0, fleet=0, bucket=0))


class FleetTest(unittest.TestCase):
    def test_rejects_reused_hosts_or_mismatched_builds(self):
        config = dict(hosts={node: f"10.0.0.{i}" for i, node in enumerate(NODES, 1)},
                      endpoint="http://10.0.0.4:9000", sha256="a" * 64)
        validate(config)
        for bad in ("127.0.0.1", "10.0.0.2", "10.0.0.4", "8.8.8.8"):
            with self.assertRaises(RuntimeError):
                validate(dict(config, hosts=dict(config["hosts"], node1=bad)))
        hosts = {node: dict(boot=node, machine=node, binary=config["sha256"], arch="amd64",
                            kernel="linux", cpus=16, fs="ext4") for node in NODES}
        verify_hosts(hosts, config["sha256"])
        for key in hosts["node1"]:
            bad = deepcopy(hosts)
            bad["node1"][key] = "node2"
            with self.assertRaises(RuntimeError):
                verify_hosts(bad, config["sha256"])

    def test_mixed_proofs_and_false_positives(self):
        before = {node: state() for node in NODES}
        after = deepcopy(before)
        expected = Counter(node1=2)
        after["node1"]["output_proofs"].update(started=2, fleet=1, bucket=1)
        for key in ("fleet", "bucket"):
            after["node1"]["durability"]["decisions"]["default"][key].update(released_outputs=1, accepted=1)
        self.assertEqual(audit(before, after, expected, 5000), dict(fleet=1, bucket=1, unknown=0))
        for section, key, value in [
            ("durability", "authoritative", False), ("durability", "generation", "b"),
            ("durability", "lease_ttl_ms", 10000), ("owner", "epoch", 3), ("owner", "eligible", 1),
            ("owner", "assignment_changes", 2), ("output_proofs", "errors", 1),
            ("fleet", "refused_outputs", 1), ("bucket", "released_outputs", 0), ("unknown", "released_outputs", 1)
        ]:
            bad = deepcopy(after)
            node = bad["node1"]
            d = node["durability"]
            sections = {**node, **d, **d["decisions"]["default"]}
            sections[section][key] = value
            with self.assertRaises(RuntimeError):
                audit(before, bad, expected, 5000)

    def test_every_returned_value_matters(self):
        owners = {"a": "node1"}
        rows = [(1, "a", "node1", i, 5) for i in (1, 2, 3)]
        self.assertEqual(check_rows(rows, owners, 3), {"a": 3})
        for bad in [rows[:2], rows[::-1], [rows[0], rows[0], rows[2]], rows[:2] + [(1, "a", "node2", 3, 5)]]:
            with self.assertRaises(RuntimeError):
                check_rows(bad, owners, 3)

    def test_witness_parser_requires_the_identity_and_both_commit_halves(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "1.wal"
            size = 4 << 20
            wal = bytearray(size)
            for seq in (1, 2):
                start = (seq - 1) * 4096
                end = size - seq * 4096
                payload = struct.pack("<4sQQQQI", b"CLB1", 7, 0, seq, 0, 1)
                payload += struct.pack("<4sQHcQQIc", b"CLE1", seq, 1, b"a", 1, seq, 1, b"b")
                payload += hashlib.sha256(payload).digest()
                header = struct.pack("<4Q", 7, seq, seq, len(payload))
                identity = struct.pack("<Q5sQ4sQQ", 5, b"node2", 4, b"test", 1, start)
                digest = hashlib.sha256(b"cellar-follower-wal-1" + identity + header + payload[-32:]).digest()
                wal[start] = wal[end + 64] = 1
                wal[start + 1:start + 1 + len(payload)] = payload
                wal[end:end + 64] = header + digest
            path.write_bytes(wal)
            rows = read_wal(path, "node2", "test", 7)
            self.assertEqual([row["seq"] for row in rows], [1, 2])
            with self.assertRaises(RuntimeError):
                read_wal(path, "node3", "test", 7)
            for offset, count in [(4097, 1), (size - 8192, 64), (size - 4096, 64)]:
                damaged = wal.copy()
                damaged[offset:offset + count] = bytes(count)
                path.write_bytes(damaged)
                with self.assertRaises(RuntimeError):
                    read_wal(path, "node2", "test", 7)

            # A torn final record before publication does not certify a write.
            wal[4096] = wal[size - 8192 + 64] = 0
            wal[4097] = 0
            path.write_bytes(wal)
            self.assertEqual([row["seq"] for row in read_wal(path, "node2", "test", 7)], [1])
            # A hole before a later descriptor must never shorten the log.
            wal[0] = wal[size - 4096 + 64] = 0
            path.write_bytes(wal)
            with self.assertRaises(RuntimeError):
                read_wal(path, "node2", "test", 7)
