# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import json
from pathlib import Path
import tempfile
import unittest

from fleet_campaign import check_owner
from fleet_matrix import audit, checksum_tree, scenarios


class CampaignTests(unittest.TestCase):
    def test_epoch_and_owner_must_be_consistent_across_ingresses(self):
        seen = {}
        for node, epoch in (("node1", 1), ("node1", 1), ("node3", 2)):
            check_owner(dict(epoch=epoch, node=node), seen)
        for node, epoch in (("node1", 2), ("node1", 1), ("node2", True), ("missing", 3)):
            with self.assertRaises(RuntimeError):
                check_owner(dict(epoch=epoch, node=node), seen)

    def test_groups_are_disjoint_and_cover_both_transports(self):
        cases = {}
        for group in ("regression", "controls", "scale", "faults"):
            for name, driver, args in scenarios(group):
                self.assertNotIn(name, cases)
                cases[name] = (driver, args)
        for transport in ("stream", "http"):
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
