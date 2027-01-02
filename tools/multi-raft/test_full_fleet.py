# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import json
import unittest

import full_fleet


class FleetTraffic(unittest.TestCase):
    def test_history_accounts_for_clean_conflicts_but_no_unknown_outcomes(self):
        history = dict(objects=32, min_versions=2, versions=81, current_bytes=1500, historical_bytes=3021)
        puts = dict(puts=83, conditional_puts=83, conflicts=2, confirmed_puts=81,
                    attempted_write_bytes=4638, confirmed_write_bytes=4521, rejected_write_bytes=117)
        full_fleet.reconcile_history(history, puts)
        clean = puts | dict(puts=81, conditional_puts=81, conflicts=0, attempted_write_bytes=4521,
                            rejected_write_bytes=0)
        full_fleet.reconcile_history(history, clean)
        for key, value in (("objects", 31), ("min_versions", 1), ("versions", 83),
                           ("versions", 80), ("current_bytes", 1617), ("historical_bytes", 3020)):
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                full_fleet.reconcile_history(history | {key: value}, puts)
        for key, value in (("puts", 84), ("conditional_puts", 82), ("conflicts", 1),
                           ("confirmed_puts", 80), ("confirmed_write_bytes", 4520),
                           ("rejected_write_bytes", 0), ("attempted_write_bytes", 4637),
                           ("conflicts", True), ("confirmed_puts", -1)):
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                full_fleet.reconcile_history(history, puts | {key: value})
        for bad in (clean | dict(puts=82, conditional_puts=82, cancelled=1),
                    clean | dict(puts=82, conditional_puts=82, failures=1),
                    clean | dict(rejected_write_bytes=1, attempted_write_bytes=4522),
                    puts | dict(confirmed_puts=82, conflicts=1),
                    puts | dict(confirmed_write_bytes=4520, rejected_write_bytes=118),
                    {k: v for k, v in puts.items() if k != "rejected_write_bytes"}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                full_fleet.reconcile_history(history, bad)

    @staticmethod
    def sample(label):
        phases = dict(resolve=0, confirm=0, admit=0)
        work = dict(assignments=0, quorum_writes=0, managed_trust_reads=75,
                    assignment_reads=0, assignment_phase_reads=phases)
        active = label in ("hot", "uniform")
        if active:
            phases.update(resolve=18, confirm=18, admit=24)
            work.update(assignments=3000, quorum_writes=60, assignment_reads=60,
                        target_per_sec=100, callers=100, burst=2 if label == "hot" else 1, p99_ms=35)
        if label == "repair":
            work = dict(groups=2, receipts=4)
        if label == "rejoin":
            work = dict(assignments=2988, load_replays=120, quorum_writes=12, exact_replays=12,
                        linearizable_reads=12)
        work["archive_interval_ms"] = 100
        row = dict(window=label, elapsed_ms=30000, leases_renewed=4, workload=work, http=dict(
            attempts=dict(heartbeat=dict(PUT=192, GET=330), fleet_head=dict(GET=1180 if active else 1200),
                          service_grant=dict(GET=20) if active else {},
                          lease=dict(PUT=30, HEAD=30), ordinary=dict(LIST=30)),
            read_detail={}, statuses={"200": 1812}, pending=0, cancelled=0))
        if label == "rejoin":
            row.update(elapsed_ms=500000, leases_renewed=3)
            row["http"]["attempts"]["fleet_head"]["PUT"] = 999
            row["http"]["statuses"]["200"] += 999
        return row

    def test_rejoin_requires_every_publication_and_replayed_load_receipt(self):
        row = self.sample("rejoin")
        full_fleet.rates(row, 100)
        for key in ("assignments", "load_replays", "quorum_writes", "exact_replays", "linearizable_reads"):
            work = row["workload"]
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "S3 rejoin"):
                full_fleet.rates(row | {"workload": work | {key: work[key] - 1}}, 100)
        for leases in (2, 4):
            with self.assertRaisesRegex(ValueError, "S3 rejoin"):
                full_fleet.rates(row | {"leases_renewed": leases}, 100)
        for category, count in (("fleet_head", 998), ("lease", 2), ("heartbeat", 31)):
            sample = self.sample("rejoin")
            http = sample["http"]
            http["statuses"]["200"] -= http["attempts"][category]["PUT"] - count
            http["attempts"][category]["PUT"] = count
            with self.subTest(category=category), self.assertRaisesRegex(ValueError, "S3 rejoin"):
                full_fleet.rates(sample, 100)

    def test_archive_mode_and_read_breakdown_are_verified(self):
        sample = self.sample("uniform")
        sample["workload"]["archive_interval_ms"] = 10_000
        http = sample["http"]
        http["attempts"].update(archive=dict(GET=2, PUT=1), group_directory=dict(HEAD=3, LIST=1))
        http["statuses"]["200"] += 7
        http["read_detail"].update(archive=dict(registry=2), group_directory=dict(head=3, other=1))
        with self.assertRaisesRegex(ValueError, "interval"):
            full_fleet.rates(sample, 100)
        self.assertEqual(full_fleet.rates(sample, 100, True)["per_second"]["reads"], 53.2)
        http["read_detail"]["archive"]["registry"] += 1
        with self.assertRaisesRegex(ValueError, "breakdown"):
            full_fleet.rates(sample, 100, True)

    def test_interrupted_repair_requires_commands_and_replays_in_separate_windows(self):
        repair = self.sample("repair")
        resume = self.sample("rejoin")
        work = dict(assignments=1992, quorum_writes=20, joint_groups=2)
        for row in (repair, resume):
            with self.assertRaises(ValueError):
                full_fleet.rates(row, 100, interrupted=True)
        repair["workload"]["interruption"] = work
        with self.assertRaisesRegex(ValueError, "throttling"):
            full_fleet.rates(repair, 100, interrupted=True)
        http = repair["http"]
        http.update(injected_slow_down=60, statuses={"200": 1752, "503": 60})
        for bad in (dict(injected_slow_down=59), dict(injected_slow_down=True),
                    dict(statuses={"200": 1751, "503": 61}),
                    dict(injected_slow_down=1201, statuses={"200": 611, "503": 1201}),
                    dict(statuses={"200": 1751, "503": 60, "429": 1}),
                    dict(statuses={"200": 1751, "503": 60, "500": 1})):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                full_fleet.rates(repair | {"http": http | bad}, 100, interrupted=True)
        resume["workload"]["repair_replays"] = 20
        for row in (repair, resume):
            full_fleet.rates(row, 100, interrupted=True)
            with self.assertRaises(ValueError):
                full_fleet.rates(row, 100)
        for key, n in work.items():
            bad = repair["workload"] | {"interruption": work | {key: n - 1}}
            with self.subTest(key=key), self.assertRaises(ValueError):
                full_fleet.rates(repair | {"workload": bad}, 100, interrupted=True)
        resume["workload"]["repair_replays"] = 19
        with self.assertRaisesRegex(ValueError, "S3 rejoin"):
            full_fleet.rates(resume, 100, interrupted=True)
        with self.assertRaisesRegex(ValueError, "suspension point"):
            full_fleet.verify("", 100, interrupted=True, rejoin=True)

    def test_serial_admissions_use_nearest_rank_and_count_slow_joins(self):
        launch = "registered 996 live services, 0 prepublished, launch 250000 ms"
        samples = [5100] * 9 + [150] * 987
        trace = launch + "\n" + full_fleet.JOINS + json.dumps(samples)
        self.assertEqual(full_fleet.registration(trace),
                         dict(services=996, launch_ms=250000, p99_ms=150, max_ms=5100))
        for invalid in (launch, trace.splitlines()[1], trace + "\n" + launch, trace + "\n" + trace,
                        trace.replace("0 prepublished", "1 prepublished"), trace.replace("250000", "150000")):
            with self.assertRaises(ValueError):
                full_fleet.registration(invalid)
        for invalid in (samples[:-1], samples + [1], [5000] * 10 + [150] * 986,
                        *([bad] + samples[1:] for bad in (False, 0, -1, 1.5, "2"))):
            with self.assertRaises(ValueError):
                full_fleet.registration(launch + "\n" + full_fleet.JOINS + json.dumps(invalid))

    def test_assignment_schedule_and_latency_must_match_the_requested_load(self):
        for label, rate, burst in (("hot", 1000, 20), ("uniform", 1000, 1), ("hot", 1, 1)):
            sample = self.sample(label)
            work = sample["workload"]
            work.update(target_per_sec=rate, assignments=rate * 30, callers=min(rate, 100), burst=burst)
            full_fleet.rates(sample, rate)
            for key, bad in (("callers", 24), ("target_per_sec", 100), ("burst", 21 - burst),
                             ("p99_ms", 250), ("p99_ms", 0), ("p99_ms", True), ("p99_ms", None)):
                with self.assertRaisesRegex(ValueError, "schedule or latency"):
                    full_fleet.rates(sample | {"workload": work | {key: bad}}, rate)
            with self.assertRaisesRegex(ValueError, "schedule or latency"):
                full_fleet.rates(sample | {"elapsed_ms": 30_251}, rate)

    def test_physical_requests_are_counted_once(self):
        result = full_fleet.rates(self.sample("hot"), 100)
        self.assertEqual(result["per_second"]["reads"], 53)
        self.assertEqual(result["per_second"]["writes"], 7.4)
        self.assertEqual(result["per_second"]["PUT"], 7.4)
        self.assertEqual(result["per_second"]["LIST"], 1)

    def test_assignment_reads_are_a_subset_and_never_subtracted_from_fleet_traffic(self):
        rows = [full_fleet.rates(self.sample(label), 100) for label in ("idle", "hot", "uniform", "repair")]
        self.assertEqual(rows[1]["reads_per_assignment"], 0.02)
        full_fleet.check_assignment_budget(rows, 21)
        with self.assertRaisesRegex(ValueError, "hot"):
            full_fleet.check_assignment_budget(rows, 20)
        rows[1]["workload"]["assignment_reads"] = 59
        with self.assertRaisesRegex(ValueError, "uniform"):
            full_fleet.check_assignment_budget(rows, 20)
        for field, value in (("assignment_reads", 0), ("assignment_reads", 59),
                             ("assignment_phase_reads", {}), ("assignment_phase_reads", None)):
            sample = self.sample("hot")
            sample["workload"][field] = value
            with self.assertRaisesRegex(ValueError, "assignment read"):
                full_fleet.rates(sample, 100)

    def test_idle_budget_counts_head_and_list_and_fails_at_the_exact_limit(self):
        row = dict(elapsed_ms=30_000, totals=dict(GET=2998, HEAD=1, LIST=1, PUT=250))
        with self.assertRaisesRegex(ValueError, "3000 reads"):
            full_fleet.check_idle_budget(row, 100)
        full_fleet.check_idle_budget(row | {"elapsed_ms": 30_001}, 100)
        with self.assertRaises(ValueError):
            full_fleet.check_idle_budget(row | {"elapsed_ms": 29_999}, 100)

    def test_missing_evidence_and_accounting_errors_invalidate_the_run(self):
        for field, value in (("leases_renewed", 3), ("elapsed_ms", 29_999)):
            with self.assertRaises(ValueError):
                full_fleet.rates(self.sample("idle") | {field: value}, 100)
        for field, value in (("pending", 1), ("cancelled", 1), ("statuses", {"200": 1800}),
                             ("statuses", {"503": 1, "200": 1811})):
            sample = self.sample("hot")
            sample["http"][field] = value
            with self.assertRaises(ValueError):
                full_fleet.rates(sample, 100)
        for field in ("assignments", "quorum_writes", "managed_trust_reads"):
            sample = self.sample("uniform")
            sample["workload"][field] = 0
            with self.assertRaises(ValueError):
                full_fleet.rates(sample, 100)

    def test_missing_or_reordered_windows_are_rejected(self):
        rows = [full_fleet.WINDOW + json.dumps(self.sample(name))
                for name in ("idle", "hot", "uniform", "repair")]
        rows += ["verified 996 service-only publications outside the managed roster",
                 "verified automatic heartbeat takeover shards=32 epoch=2",
                 "verified automatic heartbeat takeover shards=32 epoch=3",
                 "verified two repaired RF3 groups, four cell receipts and terminal removal",
                 "verified 996 current service heartbeats after repair, minimum sequence 5",
                 "verified 996 withdrawals in 12500 ms, 0 services retained"]
        self.assertEqual(len(full_fleet.verify("\n".join(rows), 100)), 4)
        extended = "\n".join([*rows, full_fleet.WINDOW + json.dumps(self.sample("rejoin"))])
        self.assertEqual(len(full_fleet.verify(extended, 100, rejoin=True)), 5)
        for family, puts, error in (("fleet_head", 1, "head mutation"), ("heartbeat", 598, "10%")):
            idle = self.sample("idle")
            counts = idle["http"]["attempts"][family]
            idle["http"]["statuses"]["200"] += puts - counts.get("PUT", 0)
            counts["PUT"] = puts
            invalid = extended.replace(rows[0], full_fleet.WINDOW + json.dumps(idle))
            with self.assertRaisesRegex(ValueError, error):
                full_fleet.verify(invalid, 100, rejoin=True)
        with self.assertRaisesRegex(ValueError, "misplaced"):
            full_fleet.verify(extended, 100)
        with self.assertRaisesRegex(ValueError, "misplaced"):
            full_fleet.verify("\n".join(rows), 100, rejoin=True)
        for old, new in (("epoch=2", "epoch=20"), ("sequence 5", "sequence 1"),
                         ("sequence 5", "sequence 0"), ("0 services retained", "1 service retained")):
            with self.assertRaises(ValueError):
                full_fleet.verify("\n".join(rows).replace(old, new), 100)
        for i in range(len(rows)):
            with self.assertRaises(ValueError):
                full_fleet.verify("\n".join(rows[:i] + rows[i + 1:]), 100)
        with self.assertRaises(ValueError):
            full_fleet.verify("\n".join([rows[1], rows[0], *rows[2:]]), 100)
