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


def mixed():
    output = sample(7).replace(scale.PARTITION_FALLBACK[0], scale.NAMED_REJOIN[0])
    for anchor, prefix in (
            ("converged: 1000 owners in 5003", "verified 984 service-only publications outside the managed roster\n"
             "registered 984 live services, 0 prepublished, launch 70000 ms"),
            ("converged: 1000 owners in 4999", "verified service rejoin at generation 2\n"
             "verified rejection of authenticated cross-partition announcement"),
            ("rejoin Suspended:", "named Suspended: completed echoes advanced from 600 to 607"),
            ("rejoin Rejoining:", "named Rejoining: completed echoes advanced from 820 to 822"),
            ("resumed all survivors", "verified 984 unchanged service boots outside the managed roster after resume"),
            ("rejoin Converged:", "named Converged: completed echoes advanced from 987 to 992"),
            ("test " + scale.NAMED_REJOIN[0], "verified 993 named application echoes across 984 service boots through RF3 repair\n"
             "verified 984 current service heartbeats after repair, minimum sequence 27\n"
             "verified 984 withdrawals in 10000 ms, 0 services retained")):
        output = output.replace(anchor, prefix + "\n" + anchor)
    return output


def rustfs():
    output = sample(7).replace(scale.PARTITION_FALLBACK[0], evidence.RUSTFS_REJOIN)

    def window(name):
        return f'all-paths start {name}\nverified fleet S3 {{"window":"{name}"}}'

    repair = "verified two repaired RF3 groups, four cell receipts and terminal removal"
    output = output.replace(repair, "\n".join([
        window("idle"), window("hot"), window("uniform"), "all-paths start repair", repair,
        'verified fleet S3 {"window":"repair"}', "all-paths start rejoin",
    ]))
    for anchor, prefix in (
            ("converged: 1000 owners in 5003", "verified 996 service-only publications outside the managed roster\n"
             "registered 996 live services, 0 prepublished, launch 312000 ms\n"
             "converged: 1000 owners in 9000 ms across 7 partitions\n"
             "verified automatic heartbeat takeover shards=32 epoch=2\n"
             "verified automatic heartbeat takeover shards=32 epoch=3"),
            ("rejoin Suspended:", "rejoin Suspended: verified 996 original service process echoes\n"
             "rejoin Suspended: verified 60 pre-loss receipts on voter 4 for group 0\n"
             "rejoin Suspended: verified 60 pre-loss receipts on voter 4 for group 1"),
            ("rejoin Rejoining:", "resumed 401 of 999 owners\nrejoin Rejoining: verified 996 original service process echoes"),
            ("resumed 901 of 999 owners", "resumed 501 of 999 owners"),
            ("resumed all survivors", "verified 996 unchanged service boots outside the managed roster after resume"),
            ("rejoin Converged:", "rejoin Converged: verified 996 original service process echoes"),
            ("resume only:", 'verified fleet S3 {"window":"rejoin"}'),
            ("test " + evidence.RUSTFS_REJOIN, "verified 996 current service heartbeats after repair, minimum sequence 121\n"
             "verified 996 withdrawals in 164000 ms, 0 services retained")):
        output = output.replace(anchor, prefix + "\n" + anchor)
    return output


def interrupted():
    output = rustfs().replace(evidence.RUSTFS_REJOIN, evidence.RUSTFS_INTERRUPTED)
    output = output.replace("all 1000 Foca listeners suspended before loss\n", "")
    marker = "all-paths start repair"
    output = output.replace(marker, marker + """
repair Witnessed: verified 4 quorum writes across 2 groups
repair Joint: verified 4 quorum writes across 2 groups, group 1 joint at revision 84
repair interrupted: 999 listeners suspended with joint reservation retained and controller stopped
repair second loss: group 1 revision 84 stopped 2 partitioned 3 leader 1 blocked 18 surviving replies 8 no write receipt or ReadIndex
repair interrupted: verified 996 original service process echoes
repair Suspended: verified 4 quorum writes across 2 groups, group 1 joint at revision 84
repair second loss: reconciled original command under both majorities
repair SlowDown: 5790 ms, youngest trust 5261 ms, 3 stale refusals, 996 original service echoes, 3 exact peers restored
repair Restarted: verified 4 quorum writes across 2 groups, group 1 joint at revision 84
repair Second: verified 4 quorum writes across 2 groups, group 0 joint at revision 90
repair restarted: verified original operation, 1 isolation and 2 settled movements""")
    for group in range(2):
        line = f"rejoin Suspended: verified 60 pre-loss receipts on voter 4 for group {group}"
        output = output.replace(line, line + "\n" + line.replace("60 pre-loss", "10 repair"))
    return output


class RejoinEvidenceTests(unittest.TestCase):
    def test_managed_trust_expiry_and_recovery_are_required_before_restart(self):
        trial = interrupted()
        report = evidence.trial(trial, 7, rustfs=True, interrupted=True)
        self.assertEqual(report["interruption"]["slow_down"], dict(
            elapsed_ms=5790, minimum_age_ms=5261, stale_refusals=3, process_echoes=996, restored_peers=3))
        line = next(s for s in trial.splitlines() if s.startswith("repair SlowDown:"))
        for old, new in (("5261 ms", "4999 ms"), ("5790 ms", "4999 ms"), ("3 stale", "2 stale"),
                         ("996 original service echoes", "995 original service echoes"),
                         ("3 exact peers", "2 exact peers"), (line, ""), (line, line + "\n" + line)):
            with self.subTest(old=old), self.assertRaises(ValueError):
                evidence.trial(trial.replace(old, new, 1), 7, rustfs=True, interrupted=True)
        with self.assertRaises(ValueError):
            evidence.trial(trial.replace(line, "") + "\n" + line, 7, rustfs=True, interrupted=True)

    def test_second_loss_requires_a_live_new_majority_and_reconciliation(self):
        trial = interrupted()
        report = evidence.trial(trial, 7, rustfs=True, interrupted=True)
        self.assertEqual(report["interruption"]["second_loss"], dict(
            stopped=2, partitioned=3, leader=1, blocked_frames=18, surviving_replies=8,
            quorum_receipts=0, membership_proofs=0, reconciled_commands=1))
        for old, new in (("group 1 revision", "group 0 revision"), ("revision 84 stopped", "revision 85 stopped"),
                         ("partitioned 3", "partitioned 2"), ("partitioned 3", "partitioned 4"),
                         ("leader 1", "leader 3"), ("leader 1", "leader 2"), ("blocked 18", "blocked 0"),
                         ("surviving replies 8", "surviving replies 0"), ("no write receipt", "write receipt"),
                         ("reconciled original", "reconciled another")):
            with self.subTest(old=old), self.assertRaises(ValueError):
                evidence.trial(trial.replace(old, new, 1), 7, rustfs=True, interrupted=True)
        for line in trial.splitlines():
            if line.startswith("repair second loss:"):
                for replacement in ("", line + "\n" + line):
                    with self.assertRaises(ValueError):
                        evidence.trial(trial.replace(line, replacement), 7, rustfs=True, interrupted=True)

    def test_restart_must_keep_the_same_joint_cut_and_cover_both_replacements(self):
        trial = interrupted()
        report = evidence.trial(trial, 7, rustfs=True, interrupted=True)
        self.assertEqual(report["interruption"]["joint_revisions"], {"0": 90, "1": 84})
        for old, new in (("84", "85"), ("1 joint", "0 joint"), ("0 joint", "1 joint"),
                         ("1 isolation", "2 isolations"), ("2 settled", "1 settled"),
                         ("10 repair", "9 repair"), ("999 listeners", "998 listeners"),
                         ("repair Restarted:", "repair Suspended:"), ("Witnessed:", "Joint:"),
                         ("repair interrupted: verified 996", "repair interrupted: verified 995"),
                         ("all-paths start repair", "all 1000 Foca listeners suspended before loss\nall-paths start repair"),
                         ("test " + evidence.RUSTFS_INTERRUPTED, "test " + evidence.RUSTFS_REJOIN)):
            with self.subTest(old=old), self.assertRaises(ValueError):
                evidence.trial(trial.replace(old, new, 1), 7, rustfs=True, interrupted=True)
        with self.assertRaises(ValueError):
            evidence.trial(trial, 7, interrupted=True)

    def test_full_storage_rejoin_requires_ordered_process_and_quorum_proofs(self):
        trial = rustfs()
        result = evidence.trial(trial, 7, rustfs=True)
        self.assertEqual(result["services"]["process_echoes"], 2988)
        self.assertEqual(result["services"]["pre_load_ms"], 9000)
        self.assertEqual(result["full_convergence_ms"]["initial"], 5003)
        for old, new in (("996 original", "995 original"), ("60 pre-loss", "59 pre-loss"),
                         ("for group 1", "for group 0"), ("996 unchanged", "995 unchanged"),
                         ("Rejoining:", "Converged:"), ("sequence 121", "sequence 1"),
                         ("0 services retained", "1 service retained"), ("live services", "seeds"),
                         ("start repair", "start hot"), ('"window":"rejoin"', '"window":"repair"'),
                         ("start idle", "start uniform"), ("1000 Foca", "999 Foca"),
                         ("epoch=2", "epoch=3"), ("501 of", "401 of"),
                         ("1000 owners in 9000", "999 owners in 9000"),
                         (evidence.RUSTFS_REJOIN, scale.NAMED_REJOIN[0])):
            with self.subTest(old=old), self.assertRaises(ValueError):
                evidence.trial(trial.replace(old, new), 7, rustfs=True)
        for line in ("verified automatic heartbeat takeover shards=32 epoch=2", "resumed 401 of 999 owners",
                     "rejoin Suspended: verified 60 pre-loss receipts on voter 4 for group 0"):
            moved = trial.replace(line + "\n", "").replace("resume only:", line + "\nresume only:")
            with self.subTest(line=line), self.assertRaises(ValueError):
                evidence.trial(moved, 7, rustfs=True)
        with self.assertRaises(ValueError):
            evidence.trial(trial, 7, mixed=True, rustfs=True)
        with self.assertRaises(ValueError):
            evidence.trial(trial, 1, rustfs=True)

    def test_profiles_must_pass_independently(self):
        one, seven = sample(1), sample(7)
        reports = evidence.report(seven + one + mixed())
        self.assertEqual([r["partitions"] for r in reports], [1, 7, 7])
        self.assertEqual(reports[0]["full_convergence_ms"]["after_last_resume"], 5023)
        self.assertEqual(reports[1]["dials"]["cold"]["timed_out"], 1)
        self.assertEqual(reports[0]["late_preferences"], 5)
        self.assertEqual(reports[1]["final_samples_scheduled"], 22)
        self.assertEqual(reports[1]["from_final_resume_start"]["p99_ms"], 3800)
        self.assertIsNone(reports[1]["services"])
        self.assertEqual(reports[2]["services"]["named_echoes"], 993)
        for invalid in ("", one, one + seven, seven.replace("1 passed", "0 passed"),
                        seven.replace(" across 7 partitions", ""),
                        seven.replace("Converged:", "Rejoining:"),
                        seven.replace("rejoin Suspended:", "cargo test --locked x\nrejoin Suspended:"),
                        seven.replace("voter 4", "voter 1"),
                        seven.replace("4 exact replays", "3 exact replays")):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                evidence.report(one + invalid + mixed())

    def test_named_calls_must_span_each_rejoin_stage(self):
        managed = sample(1) + sample(7)
        named = mixed()
        for invalid in ("", named + named, named.replace("to 822", "to 821"),
                        named.replace("820 to", "606 to"), named.replace("993 named", "991 named"),
                        named.replace("sequence 27", "sequence 1"), named.replace("984 unchanged", "983 unchanged"),
                        named.replace("0 services retained", "1 services retained"),
                        named.replace("generation 2", "generation 1"),
                        named.replace("0 prepublished", "984 prepublished")):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                evidence.report(managed + invalid)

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
                evidence.report(sample(1) + original.replace(source, change) + mixed())
        lines = original.splitlines()
        lines[5], lines[7] = lines[7], lines[5]
        with self.assertRaises(ValueError):
            evidence.report(sample(1) + "\n".join(lines) + mixed())
