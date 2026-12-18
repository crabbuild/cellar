# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

from copy import deepcopy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from fleet_release import CUTS, LIMITS, VIOLATIONS, check, plan, sha


def manifest():
    return dict(version=1, disposable=True, run="isolated", provider="lab", reviewer="operator",
                storage="object", prices="price-sheet", platform="linux", network="lab", seed="one",
                hosts=[dict(id=str(i), zone=str(i % 3)) for i in range(10)],
                adapter="a"*64, deadline_ms=10000, soak_seconds=86400,
                policy=dict(minimum_followers=2, target_followers=2, distinct_zones=True),
                candidate=dict(revision="c"*40, artifact="c"*64, lock="1"*64, build="candidate"),
                reference=dict(revision="b"*40, artifact="b"*64, lock="2"*64, build="reference"),
                objectives={case: dict.fromkeys((*LIMITS, "min_ops_s"), 1) for case in CUTS})


class ReleaseTests(unittest.TestCase):
    def test_freezes_alternating_pairs_and_two_full_soaks(self):
        runs = plan(manifest())
        self.assertEqual(len(runs), 62)
        self.assertEqual(len(set(row["prefix"] for row in runs)), len(runs))
        self.assertEqual([row["role"] for row in runs[:6]],
                         ["reference", "candidate", "candidate", "reference", "reference", "candidate"])
        self.assertEqual([r["transport"] for r in runs if r["case"] == "soak"], ["http", "stream"])

    def test_missing_or_invalid_controls_block_before_provisioning(self):
        for mutate in (lambda s: s.update(soak_seconds=86399),
                       lambda s: s["hosts"][0].update(zone="1"),
                       lambda s: s["hosts"][8].update(id="1"),
                       lambda s: s["policy"].update(minimum_followers=1),
                       lambda s: s.update(disposable=False),
                       lambda s: s["objectives"]["zone"].update(p99_ms=float("nan"))):
            spec = manifest()
            mutate(spec)
            with self.assertRaises(RuntimeError):
                plan(spec)

    def test_audit_checks_injected_loss_receipts_samples_and_original_deadline(self):
        spec = manifest()
        attempt = plan(spec)[0]
        digest = hashlib.sha256(b"value").hexdigest()
        receipt = dict(sha256=digest, ordinal=1)
        op = dict(operation_id="op", payload="value", sha256=digest, attempts=1,
                  ack=None, upstream_ack=receipt)
        snapshot = dict(receipts=dict(op=receipt), writes=1)
        ledger = [dict(cell="a", issued=[op], before=snapshot, audit_before_replay=True,
                       reconciled=snapshot)]
        active = [str(i) for i in range(6)]
        assignments = [dict(owner=n, followers=[active[(i+j) % 6] for j in (1, 2)])
                       for i, n in enumerate(active)]
        metrics = dict.fromkeys((*LIMITS, "ops_s"), 1)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            files = dict(ledger=ledger, faults=dict.fromkeys(CUTS["zone"], [1]), samples=[metrics],
                         shutdown=dict(joined=True, preserved=True))
            for name, data in files.items():
                (root / (name + ".json")).write_text(json.dumps(data))
            report = dict(attempt=attempt, seed="one", build=spec["reference"], policy=spec["policy"],
                          deadline_ms=10000, successes=1, faults=dict.fromkeys(CUTS["zone"], True),
                          placement=[dict(active=active, assignments=assignments)], metrics=metrics,
                          files={n: sha(root / (n+".json")) for n in files}, **dict.fromkeys(VIOLATIONS, 0))

            def verify(record):
                (root / "report.json").write_text(json.dumps(record))
                check(spec, attempt, root, 30)

            verify(report)
            for changes in (dict(deadline_ms=10001), dict(faults={}), dict(stale_outputs=1),
                            dict(metrics=dict(metrics, rss_bytes=0)), dict(successes=0)):
                with self.assertRaises(RuntimeError):
                    verify(dict(report, **changes))
            bad = deepcopy(ledger)
            bad[0]["before"] = dict(writes=0, receipts={})
            (root / "ledger.json").write_text(json.dumps(bad))
            with self.assertRaisesRegex(RuntimeError, "changed raw"):
                verify(report)
            report["files"]["ledger"] = sha(root / "ledger.json")
            with self.assertRaisesRegex(RuntimeError, "lost acknowledged"):
                verify(report)

    def test_failed_adapter_preserves_once_and_never_starts_next_attempt(self):
        import subprocess
        from fleet_release import run

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            adapter = root / "lab"
            adapter.write_text('#!/bin/sh\necho "$1" >> calls\ntest "$1" = preserve\n')
            adapter.chmod(0o700)
            spec = dict(manifest(), adapter=sha(adapter))
            output = root / "evidence"
            with self.assertRaises(subprocess.CalledProcessError):
                run(spec, adapter, output)
            self.assertEqual((output / "000/calls").read_text().splitlines(), ["exercise", "preserve"])
            self.assertFalse((output / "001").exists())
            self.assertFalse((output / "sha256.json").exists())
            with self.assertRaises(FileExistsError):
                run(spec, adapter, output)
