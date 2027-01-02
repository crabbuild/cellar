# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import unittest

import discovery_scale as scale
import rejoin_evidence as evidence


def sample(partitions):
    case, = scale.FALLBACK_LOOPBACK if partitions == 1 else scale.PARTITION_FALLBACK
    suffix = "" if partitions == 1 else " across 7 partitions"
    edges = 999 * 998 if partitions == 1 else 142182
    return f"""cargo test --locked -p cellule --lib -- --exact --ignored --nocapture {case}
converged: 1000 owners in 5003 ms{suffix}
converged: 1000 owners in 4999 ms{suffix}
all 1000 Foca listeners suspended before loss
verified two repaired RF3 groups, four cell receipts and terminal removal
rejoin Suspended: verified 4 quorum writes, 4 exact replays and 4 linearizable reads on voter 4 across 2 RF3 groups
resumed 1 of 999 owners
rejoin Rejoining: verified 4 quorum writes, 4 exact replays and 4 linearizable reads on voter 4 across 2 RF3 groups
resumed 901 of 999 owners
resumed all survivors, 0 publishers observed a later verified revision
verified rejoin convergence {{"owners":999,"edges":{edges},"expected_edges":{edges},"p99_ms":3800,"last_ms":5523}}
converged: 999 owners in 5023 ms{suffix}
rejoin Converged: verified 4 quorum writes, 4 exact replays and 4 linearizable reads on voter 4 across 2 RF3 groups
resume only: 5 outbound failures, missing peers: 4 admitted, 3 failed, 120 deferred
resume cold: 10 reduced rounds, 5 late preferences
resume final: 22 connected samples scheduled
resume dials cold: 30 completed, 2 failed, 1 timed out
resume dials resumed: 20 completed, 0 failed, 0 timed out
resume dials ordinary: 700 completed, 0 failed, 0 timed out
resume dials supplemental: 800 completed, 0 failed, 0 timed out
resume dials missing: 4 completed, 3 failed, 0 timed out
resume dials protocol: 900 completed, 0 failed, 0 timed out
resume deferrals: 60 during growth, 60 during backoff
test {case} ... ok
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 100 filtered out
"""


class RejoinEvidenceTests(unittest.TestCase):
    def test_profiles_must_pass_independently(self):
        one, seven = sample(1), sample(7)
        reports = evidence.report(seven + one)
        self.assertEqual([r["partitions"] for r in reports], [1, 7])
        self.assertEqual(reports[0]["full_convergence_ms"]["after_last_resume"], 5023)
        self.assertEqual(reports[1]["dials"]["cold"]["timed_out"], 1)
        self.assertEqual(reports[0]["late_preferences"], 5)
        self.assertEqual(reports[1]["final_samples_scheduled"], 22)
        self.assertEqual(reports[1]["from_final_resume_start"]["p99_ms"], 3800)
        for invalid in ("", one, one + seven, seven.replace("1 passed", "0 passed"),
                        seven.replace(" across 7 partitions", ""),
                        seven.replace("Converged:", "Rejoining:"),
                        seven.replace("rejoin Suspended:", "cargo test --locked x\nrejoin Suspended:"),
                        seven.replace("voter 4", "voter 1"),
                        seven.replace("4 exact replays", "3 exact replays")):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                evidence.report(one + invalid)

    def test_counters_and_stage_order_must_reconcile(self):
        original = sample(7)
        for source, change in (("resumed 1 of", "resumed 999 of"),
                               ("5 outbound", "6 outbound"), ("120 deferred", "119 deferred"),
                               ("4 admitted", "3 admitted"), ("0 publishers", "1000 publishers"),
                               ("5 late preferences", "1000 late preferences"),
                               ("22 connected samples", "2998 connected samples"),
                               ('"owners":999', '"owners":998'),
                               ('"edges":142182', '"edges":142180'),
                               ("142182", "10000"), ("142182", "997002"),
                               ("3800", "true"), ("3800", "5524"),
                               ("2 failed, 1 timed", "2 failed, 3 timed"),
                               ("30 completed", "1 completed"), ("dials resumed", "dials cold"),
                               ("dials cold", "dials mystery")):
            with self.subTest(change=change), self.assertRaises(ValueError):
                evidence.report(sample(1) + original.replace(source, change))
        lines = original.splitlines()
        lines[5], lines[7] = lines[7], lines[5]
        with self.assertRaises(ValueError):
            evidence.report(sample(1) + "\n".join(lines))
