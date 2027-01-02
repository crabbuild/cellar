# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import json
import unittest

import full_fleet


class FleetTraffic(unittest.TestCase):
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
        work["archive_interval_ms"] = 100
        return dict(window=label, elapsed_ms=30000, leases_renewed=4, workload=work, http=dict(
            attempts=dict(heartbeat=dict(PUT=192, GET=330), fleet_head=dict(GET=1180 if active else 1200),
                          service_grant=dict(GET=20) if active else {},
                          lease=dict(PUT=30, HEAD=30), ordinary=dict(LIST=30)),
            read_detail={}, statuses={"200": 1812}, pending=0, cancelled=0))

    def test_versions_exclude_only_proven_cas_rejections(self):
        inventory = dict(objects=32, min_versions=2, versions=64, current_bytes=1024, historical_bytes=2048)
        writes = dict(puts=64, conditional_puts=64, confirmed_puts=64, conflicts=0,
                      attempted_write_bytes=3072, confirmed_write_bytes=3072)
        verify = full_fleet.verify_heartbeat_inventory
        self.assertEqual(verify(inventory, writes), writes)
        with self.assertRaises(ValueError):
            verify(inventory, dict(writes, attempted_write_bytes=3073))
        writes.update(puts=65, conditional_puts=65, conflicts=1, attempted_write_bytes=3100)
        self.assertEqual(verify(inventory, writes), writes)
        for key, value in (("objects", 31), ("min_versions", 1), ("versions", 63),
                           ("versions", 65), ("current_bytes", 1052), ("historical_bytes", 2047)):
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                verify(dict(inventory, **{key: value}), writes)
        for key, value in (("confirmed_puts", None), ("conflicts", True), ("conflicts", 0),
                           ("conditional_puts", 64), ("attempted_write_bytes", 3072),
                           ("attempted_write_bytes", 100000), ("confirmed_write_bytes", 3000)):
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                verify(inventory, dict(writes, **{key: value}))
        # Even if storage committed all confirmed writes, an additional
        # ambiguous attempt cannot be treated as a conflict.
        with self.assertRaises(ValueError):
            verify(inventory, dict(writes, puts=66, conditional_puts=66))

    def test_independent_storage_requires_all_workers_and_exact_http_sum(self):
        def sample():
            row = self.sample("idle")
            row["workload"]["managed_trust_reads"] = 8
            row["storage"] = [dict(pid=pid, trust_reads=2, leases=1, http=dict(
                attempts=dict(lease=dict(PUT=1), fleet_head=dict(GET=1), node_directory=dict(GET=2)),
                statuses={"200": 4}, pending=0, cancelled=0, read_detail={})) for pid in range(2, 6)]
            row["coordinator_http"] = json.loads(json.dumps(row["http"]))
            row["http"]["attempts"]["lease"]["PUT"] += 4
            row["http"]["attempts"]["fleet_head"]["GET"] += 4
            row["http"]["attempts"]["node_directory"] = dict(GET=8)
            row["http"]["statuses"]["200"] += 16
            return row

        pids = full_fleet.PIDS + json.dumps(dict(coordinator=1, storage=[2, 3, 4, 5]))
        full_fleet.verify_storage(pids, [sample()], 4)
        for invalid in ("", pids + "\n" + pids, pids.replace("[2,", "[1,"), pids.replace("[2,", "[3,")):
            with self.assertRaises(ValueError):
                full_fleet.verify_storage(invalid, [sample()], 4)
        for change in (dict(pid=4), dict(leases=0), dict(trust_reads=0), dict(trust_reads=3)):
            row = sample()
            row["storage"][0].update(change)
            with self.assertRaises(ValueError):
                full_fleet.verify_storage(pids, [row], 4)
        row = sample()
        row["storage"].pop()
        with self.assertRaises(ValueError):
            full_fleet.verify_storage(pids, [row], 4)
        row = sample()
        row["http"]["attempts"]["node_directory"]["GET"] -= 1
        with self.assertRaisesRegex(ValueError, "reconcile"):
            full_fleet.verify_storage(pids, [row], 4)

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
        for old, new in (("epoch=2", "epoch=20"), ("sequence 5", "sequence 1"),
                         ("sequence 5", "sequence 0"), ("0 services retained", "1 service retained")):
            with self.assertRaises(ValueError):
                full_fleet.verify("\n".join(rows).replace(old, new), 100)
        for i in range(len(rows)):
            with self.assertRaises(ValueError):
                full_fleet.verify("\n".join(rows[:i] + rows[i + 1:]), 100)
        with self.assertRaises(ValueError):
            full_fleet.verify("\n".join([rows[1], rows[0], *rows[2:]]), 100)
