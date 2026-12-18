# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from fleet_campaign import CampaignProxy, StoreTiming, check_owner
from fleet_matrix import audit, checksum_tree, scenarios


class CampaignTests(unittest.TestCase):
    def test_store_timing_is_bounded_and_never_retains_resource_names(self):
        timing = StoreTiming()
        for _ in range(300):
            timing.record("GET", "fleet/incoming/private", 200, 500)
        timing.record("GET", "nodes/private", 200, 2)
        timing.record("PUT", "nodes/private", None, 3500)
        sample = timing.snapshot()
        self.assertEqual(sample["totals"]["registry_GET"], dict(count=300, slow=300, max_ms=500))
        self.assertEqual(sample["totals"]["lease_PUT"]["transport_errors"], 1)
        self.assertEqual(sample["totals"]["lease_GET"]["max_ms"], 2)
        self.assertEqual(len(sample["slow"]), 256)
        self.assertIsNone(sample["slow"][-1]["status"])
        self.assertNotIn("private", json.dumps(sample))

    def test_proxy_uses_fresh_upstream_connections_without_retrying_lost_writes(self):
        handler = object.__new__(CampaignProxy)
        handler.command, handler.path, handler.headers = "PUT", "/lab/nodes/n.json", {}
        handler.server = Mock(backend="rustfs", timing=StoreTiming())
        first, second = Mock(), Mock()
        first.getresponse.return_value.status = 200
        second.getresponse.side_effect = ConnectionResetError()
        with patch("fleet_witness.http.client.HTTPConnection", side_effect=[first, second]):
            handler.exchange("nodes/n.json", b"first")
            with self.assertRaises(ConnectionResetError):
                handler.exchange("nodes/n.json", b"second")
        for connection in (first, second):
            connection.request.assert_called_once()
            connection.close.assert_called_once()
        totals = handler.server.timing.snapshot()["totals"]["lease_PUT"]
        self.assertEqual(totals["count"], 2)
        self.assertEqual(totals["transport_errors"], 1)

    def test_epoch_and_owner_must_be_consistent_across_ingresses(self):
        seen = {}
        for node, epoch in (("node1", 1), ("node1", 1), ("node3", 2)):
            check_owner(dict(epoch=epoch, node=node), seen)
        for node, epoch in (("node1", 2), ("node1", 1), ("node2", True), ("missing", 3)):
            with self.assertRaises(RuntimeError):
                check_owner(dict(epoch=epoch, node=node), seen)

    def test_groups_are_disjoint_and_cover_both_transports(self):
        cases = {}
        for group in ("regression", "controls", "scale", "faults", "canary", "renewal"):
            for name, driver, args in scenarios(group):
                self.assertNotIn(name, cases)
                cases[name] = (driver, args)
        for transport in ("stream", "http"):
            self.assertEqual(cases["renewal-" + transport], ("lease", ["--transport", transport]))
            self.assertEqual(cases["canary-" + transport], ("canary", ["--transport", transport]))
            self.assertIn("10000", cases["scale-" + transport][1])
            self.assertIn("--reset-cycles", cases["reset-" + transport][1])
            for mode in ("fleet", "protected", "bucket"):
                self.assertIn("128", cases[mode + "-" + transport][1])

    def test_changed_evidence_failed_and_missing_attempts_refuse(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "manifest.json").write_text(json.dumps(dict(groups=["controls"])))
            results = [dict(name=n, status=0) for n, _, _ in scenarios("controls")]

            def record(rows):
                (root / "attempts.json").write_text(json.dumps(rows))
                (root / "sha256.json").write_text(json.dumps(checksum_tree(root)))

            record(results)
            self.assertEqual(audit(root), 7)
            (root / "attempts.json").write_text("[]")
            with self.assertRaisesRegex(RuntimeError, "changed evidence"):
                audit(root)
            record(results[:-1])
            with self.assertRaisesRegex(RuntimeError, "missing"):
                audit(root)
            results[1]["status"] = 1
            record(results)
            with self.assertRaisesRegex(RuntimeError, "failed"):
                audit(root)
