# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import unittest
from unittest.mock import MagicMock, patch

import discovery_scale as scale
import store_probe
import trial_clock
from test_named_service_evidence import service_windows


def results(names, *, include_windows=True):
    windows = service_windows() if include_windows and tuple(names) == scale.PARTITION_POLICY else ""
    return (windows + "".join(f"test {name} ... ok\n" for name in names)
            + f"test result: ok. {len(names)} passed; 0 failed; 0 ignored; 1 filtered out\n")


class DiscoveryScaleTests(unittest.TestCase):
    def test_catalog_checks_require_service_windows_even_after_libtest_success(self):
        success = subprocess.CompletedProcess([], 0, results(scale.PARTITION_POLICY, include_windows=False))
        with patch("subprocess.run", return_value=success), contextlib.redirect_stdout(io.StringIO()), \
                self.assertRaisesRegex(ValueError, "service windows"):
            scale.run(("cellule", "--test", "native_raft_fleet_catalog"), scale.PARTITION_POLICY)

    def test_store_clock_requires_the_whole_offset_interval_inside_the_budget(self):
        context = "colima-cellule-multi-raft-test"
        with patch("time.time_ns", side_effect=[10**9, 1_200_000_000] * 3), \
                patch("subprocess.check_output", return_value=b"600000000"), \
                self.assertRaisesRegex(ValueError, "500 ms"):
            scale.check_store_clock(context)
        with patch("time.time_ns", side_effect=[10**9, 1_200_000_000] * 2), \
                patch("subprocess.check_output", side_effect=[b"1600000000", b"1100000000"]) as ssh:
            scale.check_store_clock(context)
            self.assertEqual(ssh.call_count, 2)
            self.assertEqual(ssh.call_args.args[0][3], "cellule-multi-raft-test")

    def test_private_comparison_uses_only_the_owned_versioned_bucket(self):
        backend = Path("private")
        record = dict(context="colima-cellule-multi-raft", endpoint="http://127.0.0.1:9000",
                      owner="cellule-multi-raft-0000000000000000")
        keys = dict(RUSTFS_ACCESS_KEY="access", RUSTFS_SECRET_KEY="secret")
        with patch.dict(os.environ, AWS_SESSION_TOKEN="ambient", CELLULE_CELL_GROUPS_RUSTFS_CONTROL="foreign"), \
                patch("cell_groups.backend", return_value=(record, keys)), \
                patch("discovery_scale.check_store_clock"), patch("store_probe.probe") as probe:
            first, _ = scale.heartbeat_environment(backend)
            second, _ = scale.heartbeat_environment(backend)
            self.assertNotIn("AWS_SESSION_TOKEN", first)
            self.assertNotIn("CELLULE_CELL_GROUPS_RUSTFS_CONTROL", first)
            self.assertNotEqual(first["CELLULE_CELL_GROUPS_RUSTFS_BUCKET"],
                                second["CELLULE_CELL_GROUPS_RUSTFS_BUCKET"])
            probe.assert_called_with(record["endpoint"], second["CELLULE_CELL_GROUPS_RUSTFS_BUCKET"],
                                     "access", "secret", versioned=True)
            probe.side_effect = RuntimeError("historical read failed")
            with patch("subprocess.run") as run, self.assertRaisesRegex(RuntimeError, "historical read"):
                scale.hybrid(backend)
            run.assert_not_called()

    def test_load_and_recovery_use_the_selected_backend_and_recheck_its_clock(self):
        root = Path("private")
        env = {"CELLULE_CELL_GROUPS_RUSTFS_BUCKET": "isolated"}
        for flag, cases in (("--hybrid-load", (scale.ORIGIN_PROOF, *scale.LOAD)), ("--hybrid-recovery", scale.RECOVERY),
                            ("--hybrid-churn", scale.CHURN)):
            with self.subTest(flag=flag), patch("sys.argv", ["test", flag, "--backend", str(root)]), \
                    patch("discovery_scale.heartbeat_environment", return_value=(env, "vm")) as setup, \
                    patch("trial_clock.observe", side_effect=lambda *a: contextlib.nullcontext({})) as monitor, \
                    patch("discovery_scale.check_store_clock", side_effect=[0, ValueError("drift")]) as clock, \
                    patch("subprocess.run", return_value=subprocess.CompletedProcess(
                        [], 0, results(cases), "")) as run, contextlib.redirect_stdout(io.StringIO()):
                with self.assertRaisesRegex(ValueError, "drift"):
                    scale.main()
                setup.assert_called_once_with(root.resolve())
                self.assertEqual(run.call_args.kwargs["env"], env)
                self.assertEqual(run.call_args.args[0][-len(cases):], list(cases))
                self.assertEqual(clock.call_count, 2)
                self.assertEqual(monitor.call_count, 2)
                monitor.assert_called_with("vm")

    def test_transient_clock_steps_and_coverage_gaps_invalidate_successful_load(self):
        observed = dict(samples=200, range_ns=125_000_000, gap_ns=55_000_000)
        trial_clock.verify(observed, observed, offset_ns=250_000_000)
        with self.assertRaisesRegex(ValueError, "500 ms"):
            trial_clock.verify(observed, observed, offset_ns=250_000_001)
        for invalid in (dict(range_ns=5_400_000_000), dict(samples=1),
                        dict(gap_ns=500_000_001), dict(range_ns=-1)):
            with self.assertRaises(ValueError):
                trial_clock.verify(observed | invalid)
        case = scale.RECOVERY
        stepped = observed | dict(range_ns=5_400_000_000)
        with patch("trial_clock.observe", return_value=contextlib.nullcontext(stepped)), \
                patch("subprocess.run", return_value=subprocess.CompletedProcess([], 0, results(case), "")), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()), \
                self.assertRaisesRegex(ValueError, "500 ms"):
            scale.run_hybrid(case, None)

    def test_version_inventory_follows_both_markers_and_counts_payloads_once(self):
        def row(key, version, size, current="true"):
            return (f"<Version><Key>private/{key}</Key><VersionId>{version}</VersionId>"
                    f"<IsLatest>{current}</IsLatest><Size>{size}</Size></Version>")

        def page(body, cursor=""):
            return (200, {}, (f'<ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                    f'<Name>bucket</Name><Prefix>private/</Prefix>{body}'
                    f'<IsTruncated>{str(bool(cursor)).lower()}</IsTruncated>{cursor}'
                    '</ListVersionsResult>').encode())

        def inventory():
            return store_probe.version_inventory("local", "bucket", "access", "secret", "private/")

        key = "<NextKeyMarker>private/a</NextKeyMarker>"
        cursor = key + "<NextVersionIdMarker>a+/1</NextVersionIdMarker>"
        first = row("a", "a+/1", 3)
        history = row("a", "prior", 7, "false")
        last = row("b", "last", 5) + row("b", "original", 1, "false")
        with patch("store_probe._client") as client:
            client.return_value.side_effect = [page(first, cursor), page(history + last)]
            self.assertEqual(inventory(), dict(objects=2, versions=4, historical_versions=2, min_versions=2,
                                               current_bytes=8, historical_bytes=8, list_pages=2))
            self.assertEqual(client.return_value.call_args.kwargs["query"],
                             "key-marker=private%2Fa&max-keys=1000&prefix=private%2F&version-id-marker=a%2B%2F1&versions=")
        for responses in (
                [(403, {}, b"")], [(200, {}, b"<partial>")], [page("")], [page(first, key)],
                [page(first, cursor), page(history, cursor)], [page(last + first)],
                [page(history)], [page(first + first)], [page(first + row("a", "a+/1", 3, "false"))],
                [page(first.replace("private/", "foreign/"))], [page(row("a", "null", 1))],
                [page(first + "<DeleteMarker/>")], [page(first.replace("3", "-1"))]):
            with patch("store_probe._client") as client, self.assertRaises(RuntimeError):
                client.return_value.side_effect = responses
                inventory()

    def test_retained_versions_require_every_shard_or_individual_history(self):
        env = dict(CELLULE_CELL_GROUPS_RUSTFS_ENDPOINT="local", CELLULE_CELL_GROUPS_RUSTFS_BUCKET="isolated",
                   CELLULE_CELL_GROUPS_RUSTFS_PREFIX="comparison", AWS_ACCESS_KEY_ID="access",
                   AWS_SECRET_ACCESS_KEY="secret")

        def counts(endpoint, bucket, access, secret, prefix):
            self.assertEqual((endpoint, bucket, access, secret), ("local", "isolated", "access", "secret"))
            objects = 42 if "-churn-" in prefix else (32 if "996-true-" in prefix else 996)
            return dict(objects=objects, min_versions=2)

        with patch("store_probe.version_inventory", side_effect=counts) as observe:
            for cases in (scale.LOAD, scale.RECOVERY, scale.HYBRID, scale.CHURN):
                report = scale.retained_heartbeats(env, cases)
                self.assertEqual([item["case"] for item in report], list(cases))
                self.assertNotIn("secret", json.dumps(report))
            prefixes = {call.args[-1] for call in observe.call_args_list}
            self.assertEqual(len(prefixes), 13)
            for targeted in ("true", "false"):
                self.assertIn(f"comparison/services-996-true-churn-{targeted}/materialized/", prefixes)
            self.assertIn("comparison/services-996-true-default-true/materialized/", prefixes)
            self.assertIn("comparison/services-996-false-shared-true/materialized/", prefixes)
        for n, minimum in ((31, 10), (32, 1), (996, 3)):
            with patch("store_probe.version_inventory", return_value=dict(objects=n, min_versions=minimum)), \
                    self.assertRaisesRegex(ValueError, "Incomplete retained"):
                scale.retained_heartbeats(env, scale.RECOVERY)

    def test_reconcile_retention_by_profile_even_if_libtest_reorders_cases(self):
        def record(batch, writes, size):
            empty = dict(puts=0, conditional_puts=0, attempted_write_bytes=0)
            active = dict(puts=writes, conditional_puts=writes, attempted_write_bytes=size)
            return "service traffic through shutdown " + json.dumps(dict(
                batches=active if batch else empty, individual=empty if batch else active))

        def inventory(case, versions, size):
            return dict(case=case, versions=versions, current_bytes=1, historical_bytes=size - 1)

        a = record(True, 13, 59)
        b = record(False, 25, 35)
        scale.reconcile_heartbeats(a, [inventory(scale.RECOVERY[0], 13, 59)])
        pair = [inventory(scale.HYBRID[0], 25, 35), inventory(scale.HYBRID[1], 13, 59)]
        scale.reconcile_heartbeats(a + "\n" + b, pair)
        for invalid in ("", a, b, a + "\n" + a, record(True, 12, 59) + "\n" + b,
                        a + "\n" + record(False, 25, 36), a + "\n" + record(False, 26, 35)):
            with self.assertRaises(ValueError):
                scale.reconcile_heartbeats(invalid, pair)

        def sample(mode, target):
            return "verified assignment load " + json.dumps(dict(mode=mode, shared=True, batch=True, target=target))
        active = next(key for key in scale.LOAD if key.endswith("batch_shared"))
        inventory_rows = [inventory(active, 13, 59), inventory(active + "_targeted", 14, 70)]
        logs = [sample("targeted", "hot"), sample("targeted", "uniform"), record(True, 14, 70),
                sample("active", "hot"), sample("active", "uniform"), a]
        scale.reconcile_heartbeats("\n".join(logs), inventory_rows)
        for invalid in (logs[1:], logs + [logs[0]], logs[:2] + [a] + logs[3:5] + [logs[2]]):
            with self.assertRaises(ValueError):
                scale.reconcile_heartbeats("\n".join(invalid), inventory_rows)

    def test_only_churn_accepts_both_formats_and_requires_both_histories(self):
        def traffic(individual=2, conditional=2, batches=4):
            return "service traffic through shutdown " + json.dumps(dict(
                batches=dict(puts=batches, conditional_puts=batches, attempted_write_bytes=34),
                individual=dict(puts=individual, conditional_puts=conditional, attempted_write_bytes=12)))

        def sample(mode):
            return "verified service churn " + json.dumps(dict(mode=mode)) + "\n"

        inventory = [dict(case=key, versions=6, current_bytes=26, historical_bytes=20) for key in scale.CHURN]
        a, b = sample("active"), sample("targeted")
        tail = "\n" + b + traffic()
        scale.reconcile_heartbeats(b + traffic() + "\n" + a + traffic(), inventory)
        for invalid in (traffic(), b + traffic(), a + a + traffic(), a + traffic(0, 0),
                        a + traffic(conditional=1), a + traffic(batches=5)):
            with self.assertRaises(ValueError):
                scale.reconcile_heartbeats(invalid + tail, inventory)
        for wrong in (dict(current_bytes=27), dict(case=scale.RECOVERY[0])):
            with self.assertRaises(ValueError):
                scale.reconcile_heartbeats(a + traffic() + tail, [inventory[0] | wrong, inventory[1]])

    def test_churn_requires_each_slot_and_both_recoveries(self):
        def evidence(mode):
            yield "verified 996 service-only publications outside the managed roster"
            for epoch in (2, 3):
                yield f"verified automatic heartbeat takeover shards=32 epoch={epoch}"
            if mode == "active":
                yield "verified churn convergence " + json.dumps(dict(
                    owners=1000, p99_ms=12500, last_ms=34000, edges=142300, expected_edges=142300,
                    renewals=dict(peak_renewing=1, confirmed=2, roster_changes=3)))
            else:
                yield "all 1000 Foca listeners suspended before loss"
            yield "verified service churn " + json.dumps(dict(
                mode=mode, partitions=7, elapsed_ms=60000, quorum_writes=20,
                timings_ms=[[i * 6000, 805] for i in range(10)]))
            yield "verified two repaired RF3 groups, four cell receipts and terminal removal"
            yield "verified 20 churn command receipts after both RF3 repairs"
            if mode == "targeted":
                yield "verified 999 survivors with gossip suspended after both repairs"
            yield "verified 996 current service heartbeats after repair, minimum sequence 3"
            yield "verified 996 withdrawals in 8000 ms, 0 services retained"

        rows = [*evidence("targeted"), *evidence("active")]
        output = "\n".join(rows)
        scale.verify_recovery(output, churn=True)
        with self.assertRaisesRegex(ValueError, "30000 ms.*34000 ms.*1 renewing.*3 roster changes.*2 confirmed"):
            scale.verify_recovery(output.replace("12500", "30000"), churn=True)
        with self.assertRaisesRegex(ValueError, "renewal counts"):
            scale.verify_recovery(output.replace('"confirmed": 2', '"confirmed": -1'), churn=True)
        for row in set(rows):
            for replacement in ("", row + "\n" + row):
                with self.assertRaises(ValueError):
                    scale.verify_recovery(output.replace(row, replacement, 1), churn=True)
        for old, new in (("12500", "30000"), ("142300", "142299"), ("targeted", "active"),
                         ("[6000, 805]", "[6500, 805]"), ("805", "5000"),
                         ("[0, 805], ", ""), ('"quorum_writes": 20', '"quorum_writes": 19'),
                         ('"partitions": 7', '"partitions": 6'), ("60000", "59999")):
            with self.subTest(change=new), self.assertRaises(ValueError):
                scale.verify_recovery(output.replace(old, new, 1), churn=True)

    def test_versioned_probe_requires_the_original_bytes_and_version(self):
        def reply(status=200, body=b"", etag=None, version=None, modified="now", length="6"):
            response = MagicMock(status=status, headers={"ETag": etag, "x-amz-version-id": version,
                                                        "Last-Modified": modified, "Content-Length": length})
            response.read.return_value = body
            return response

        for version, body, change, origin in [
            ("v+/1", b"first", {}, {}), ("v2", b"first", {}, {}), ("v+/1", b"second", {}, {}),
            *(("v+/1", b"first", delta, {}) for delta in (
                {"version": "v+/1"}, {"etag": "a"}, {"modified": "later"}, {"length": "5"})),
            *(("v+/1", b"first", {}, delta) for delta in (
                {"version": "v2"}, {"etag": "b"}, {"modified": "later"}, {"length": "6"}, {"status": 404})),
        ]:
            valid = not change and not origin and version == "v+/1" and body == b"first"
            replies = [reply(), reply(), reply(etag="a", version="v+/1"), reply(body=b"first"),
                       reply(412), reply(etag="b", version="v2"), reply(412),
                       reply(body=b"second", etag="b", version="v2"),
                       reply(**{**dict(etag="b", version="v2"), **change}),
                       reply(body=body, etag="a", version=version, length="5"),
                       reply(**{**dict(etag="a", version="v+/1", length="5"), **origin})]
            with self.subTest(version=version, body=body, head=change, origin=origin), \
                    patch("urllib.request.urlopen", side_effect=replies) as request, \
                    contextlib.nullcontext() if valid else self.assertRaises(RuntimeError):
                store_probe.probe("http://127.0.0.1:9000", "bucket", "access", "secret", versioned=True)
                self.assertEqual(request.call_args_list[-3].args[0].method, "HEAD")
                for call, method in zip(request.call_args_list[-2:], ("GET", "HEAD")):
                    self.assertEqual(call.args[0].method, method)
                    self.assertTrue(call.args[0].full_url.endswith("?versionId=v%2B%2F1"))

    def test_hybrid_requires_both_profiles_and_normalizes_by_duration(self):
        sample = "verified heartbeat sample owners=996 batch={} elapsed_ms={} puts={} gets=3000 historical_gets=0"
        raw = "heartbeat read dispatches batch={} raw={} previous_receipts={} following_receipts={}\n"
        direct = raw.format("false", 2998, 1, 3) + sample.format("false", 10_000, 2000)
        batch = raw.format("true", 3000, 0, 0) + sample.format("true", 12_000, 240)
        output = direct + "\n" + batch
        self.assertEqual(scale.verify_heartbeat_rates(output), {"false": 200, "true": 20})
        for invalid in ("", direct, batch, direct + "\n" + direct, output.replace("240", "241"),
                        output.replace("12000", "9000"), output.replace("puts=2000 ", "puts=0 "),
                        output.replace("2998", "2997"), output.replace("raw=2998", "raw=?"),
                        output + "\n" + raw.format("false", 2998, 1, 3),
                        output.replace(raw.format("false", 2998, 1, 3), raw.format("false", 999, 0, 2001)),
                        output.replace(raw.format("true", 3000, 0, 0), raw.format("true", 3000, 1, 1))):
            with self.assertRaises(ValueError):
                scale.verify_heartbeat_rates(invalid)

    def test_suspended_recovery_requires_all_owners_and_both_groups(self):
        rows = [
            "verified 996 service-only publications outside the managed roster",
            "verified automatic heartbeat takeover shards=32 epoch=2",
            "verified automatic heartbeat takeover shards=32 epoch=3",
            "all 1000 Foca listeners suspended before loss",
            "verified two repaired RF3 groups, four cell receipts and terminal removal",
            "verified 999 survivors with gossip suspended after both repairs",
            "verified 996 current service heartbeats after repair, minimum sequence 3",
            "verified 996 withdrawals in 8000 ms, 0 services retained",
        ]
        output = "\n".join(rows)
        scale.verify_recovery(output)
        with self.assertRaisesRegex(ValueError, "renewal"):
            scale.verify_recovery(output.replace("sequence 3", "sequence 1"))
        for row in rows:
            with self.assertRaises(ValueError):
                scale.verify_recovery(output.replace(row, ""))
            with self.assertRaises(ValueError):
                scale.verify_recovery(output + "\n" + row)

    def test_load_requires_complete_profiles_and_price_units(self):
        def sample(mode, batch, shared, target):
            return dict(mode=mode, target=target, batch=batch, shared=shared, owners=996, callers=100,
                        verified=10_000, elapsed_ms=10_000, p99_ms=200,
                        phase_p99_ms=dict(queue=50, connect=150, challenge=120),
                        resolve_reads=250 if shared else 500, confirm_reads=250 if shared else 500,
                        admit_reads=250 if shared else 500, managed_trust_reads=300, heartbeat_reads=42,
                        movement_reads=0, authority_heads=0, automatic_renewals=0, renewal_reads=0, renewal_puts=0,
                        client_reads=500 if shared else 1000, availability_gets=5000 if batch and not shared else 3000,
                        availability_puts=200 if batch else 2000, historical_gets=20 if batch else 0,
                        historical_heads=10 if batch and shared else 0,
                        conditional_puts=200 if batch else 2000, other_format_puts=0,
                        availability_heads=1000 if batch else 0, availability_lists=0,
                        availability_read_bytes=(2 if batch and not shared else 1) * 1024**3, availability_write_bytes=23,
                        authority_gets=123, authority_puts=0, errors=0, conflicts=0, cancelled=0)
        rows = [sample(mode, b, s, t) for mode in ("active", "targeted")
                for b in (False, True) for s in (False, True) for t in ("hot", "uniform")]

        def report(items):
            return "\n".join("verified assignment load " + json.dumps(x) for x in items)

        result = scale.compare_load(report(rows), (1, 2, 3))
        self.assertEqual(len(result), 16)
        self.assertEqual(len(set(scale.LOAD)), 8)
        self.assertEqual(sum(case.endswith("_targeted") for case in scale.LOAD), 4)
        self.assertEqual(result[0]["availability_reads"], 3000)
        self.assertEqual(result[-1]["availability_reads"], 4000)
        self.assertEqual(result[-1]["historical_reads"], 30)
        self.assertEqual(result[0]["estimated_availability_cost"], 10.0)
        self.assertEqual(result[-1]["estimated_availability_cost"], 7.4)
        for field, value in (("availability_heads", 3000), ("availability_read_bytes", 0),
                             ("availability_read_bytes", 2 * 1024**3)):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "targeted uniform"):
                scale.compare_load(report([*rows[:-1], dict(rows[-1], **{field: value})]))
        for invalid in (rows[:8], rows[8:], rows[:-1], rows + rows[:1]):
            with self.assertRaises(ValueError):
                scale.compare_load(report(invalid))
        for phases in (None, [], dict(queue=0, challenge=1),
                       *(dict(queue=0, connect=value, challenge=1) for value in (-1, True, 201))):
            with self.subTest(phases=phases), self.assertRaisesRegex(ValueError, "phase latency"):
                scale.compare_load(report([dict(rows[0], phase_p99_ms=phases), *rows[1:]]))
        for field, value in [("verified", 9999), ("p99_ms", 250), ("cancelled", 1),
                             ("elapsed_ms", 10300), ("availability_puts", 201),
                             ("authority_puts", 1), ("automatic_renewals", 1), ("renewal_puts", 1),
                             ("renewal_reads", -1), ("authority_heads", True),
                             ("availability_heads", 0), ("client_reads", 501), ("batch", 1),
                             ("historical_heads", 1000), ("historical_gets", 3001),
                             ("conditional_puts", 199), ("other_format_puts", 1),
                             ("admit_reads", 251), ("confirm_reads", 0), ("managed_trust_reads", 0),
                             ("availability_lists", 1), ("mode", "active"), ("mode", "observe_only")]:
            bad = [dict(row) for row in rows]
            bad[-2][field] = value
            with self.assertRaises(ValueError, msg=field):
                scale.compare_load(report(bad))

        # Both one-factor comparisons can pass while enabling both changes
        # misses the original baseline. One failing mode invalidates the pair.
        bad = [dict(row) for row in rows]
        for row in bad:
            if row["mode"] == "targeted" and row["batch"]:
                row["client_reads"] *= 2
                row["resolve_reads"] *= 2
                row["confirm_reads"] *= 2
        with self.assertRaisesRegex(ValueError, "targeted hot-target"):
            scale.compare_load(report(bad))
        bad = [dict(row) for row in rows]
        for row in bad:
            if row["mode"] == "active" and row["shared"]:
                row["availability_gets"] *= 2
                row["availability_puts"] *= 2
                row["conditional_puts"] *= 2
        with self.assertRaisesRegex(ValueError, "active steady-state"):
            scale.compare_load(report(bad))

    @staticmethod
    def load_proofs(overload=False):
        for batch in (True, False):
            for mode in ("targeted", "active"):
                for shared in (True, False):
                    yield "verified 996 service-only publications outside the managed roster"
                    if batch:
                        for epoch in (2, 3):
                            yield f"verified automatic heartbeat takeover shards=32 epoch={epoch}"
                    if mode == "targeted":
                        yield "all 1000 Foca listeners suspended before loss"
                    if overload and batch and shared:
                        yield "verified assignment overload " + json.dumps(dict(
                            mode=mode, bursts=600, hot_verified=19_200, uniform_verified=38_400,
                            overloaded=19_200, elapsed_ms=60_002, burst_p99_ms=61, burst_max_ms=150,
                            availability_gets=720, availability_heads=100_000, read_bytes=12_000_000,
                            historical_gets=5, historical_heads=33, check_max_ms=2,
                            puts=380, authority_puts=0))
                    for target in ("hot", "uniform"):
                        row = dict(batch=batch, shared=shared, mode=mode, target=target)
                        yield "verified assignment load " + json.dumps(row)
                    yield "verified two repaired RF3 groups, four cell receipts and terminal removal"
                    if mode == "targeted":
                        yield "verified 999 survivors with gossip suspended after both repairs"
                    yield "verified 996 current service heartbeats after repair, minimum sequence 3"
                    yield "verified 996 withdrawals in 8000 ms, 0 services retained"

    def test_overload_requires_both_modes_and_exact_typed_outcomes_before_recovery(self):
        lines = list(self.load_proofs(overload=True))
        output = "\n".join(lines)
        scale.verify_recovery(output, load=True, overload=True)
        with self.assertRaises(ValueError):
            scale.verify_recovery(output, load=True)
        proofs = [line for line in lines if line.startswith("verified assignment overload ")]
        self.assertEqual(len(proofs), 2)
        for proof in proofs:
            for replacement in ("", proof + "\n" + proof, proofs[1 - proofs.index(proof)]):
                with self.assertRaises(ValueError):
                    scale.verify_recovery(output.replace(proof, replacement, 1), load=True, overload=True)
        for key, value in (("authority_puts", 1), ("overloaded", 19_199), ("uniform_verified", 0),
                           ("hot_verified", True), ("bursts", 599), ("burst_max_ms", 2000),
                           ("historical_gets", 721), ("historical_heads", 100_000), ("check_max_ms", -1),
                           ("elapsed_ms", 59_999), ("puts", 0), ("availability_heads", 0)):
            row = json.loads(proofs[0].removeprefix("verified assignment overload "))
            row[key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                scale.verify_overload("verified assignment overload " + json.dumps(row))

    def test_each_load_case_needs_its_own_recovery_proofs(self):
        lines = list(self.load_proofs())
        scale.verify_recovery("\n".join(lines), load=True)
        # Preserve global totals while moving a proof to the adjacent case.
        boundary = lines.index("verified 996 withdrawals in 8000 ms, 0 services retained") + 1
        for index, line in enumerate(lines[:boundary]):
            moved = lines.copy()
            moved.insert(boundary + 3, moved.pop(index))
            with self.subTest(line=line), self.assertRaises(ValueError):
                scale.verify_recovery("\n".join(moved), load=True)
        reversed_takeovers = lines.copy()
        reversed_takeovers[1:3] = reversed(reversed_takeovers[1:3])
        for bad in (lines[:-1], [*lines, lines[0]], lines[1:] + [lines[0]], reversed_takeovers):
            with self.assertRaises(ValueError):
                scale.verify_recovery("\n".join(bad), load=True)

    def test_repeat_load_keeps_the_failure_in_the_second_matrix(self):
        log = "\n".join(self.load_proofs())
        with patch("discovery_scale.run_hybrid", return_value=log) as run, \
                patch("discovery_scale.compare_load", side_effect=[[], ValueError("miss")]), \
                contextlib.redirect_stderr(io.StringIO()), self.assertRaisesRegex(ValueError, "miss"):
            scale.sustained(None, repetitions=2)
        self.assertEqual(run.call_count, 2)
        with patch("discovery_scale.run_hybrid", return_value=log.replace("epoch=2", "epoch=3", 1)), \
                patch("discovery_scale.compare_load", return_value=[]), \
                contextlib.redirect_stderr(io.StringIO()), self.assertRaisesRegex(ValueError, "epoch"):
            scale.sustained(None)

    def test_repeat_load_uses_fresh_explicit_prefixes(self):
        key = "CELLULE_CELL_GROUPS_RUSTFS_PREFIX"
        with patch.dict(os.environ, {key: "private"}), patch("subprocess.run",
                return_value=subprocess.CompletedProcess([], 0, results((scale.ORIGIN_PROOF, *scale.LOAD)), "")) as run, \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            with patch.dict(os.environ, {"CELLULE_TEST_DISCOVERY_OVERLOAD": "1"}):
                scale.run_hybrid(scale.LOAD, None)
                scale.run_hybrid(scale.LOAD, None, overload=True)
            self.assertNotIn("CELLULE_TEST_DISCOVERY_OVERLOAD", run.call_args_list[0].kwargs["env"])
            self.assertEqual(run.call_args_list[1].kwargs["env"]["CELLULE_TEST_DISCOVERY_OVERLOAD"], "1")
            prefixes = {call.kwargs["env"][key] for call in run.call_args_list}
            self.assertEqual(len(prefixes), 2)
            self.assertTrue(all(prefix.startswith("private/load-") for prefix in prefixes))
            self.assertEqual(os.environ[key], "private")

    def test_exact_case_inventory(self):
        cases = ("first", "second")
        scale.verify(results(cases[::-1]), cases)
        for output in (results(()), results(cases[:1]), results(("first", "first")),
                       results(("first", "other")), results(cases) + results(cases),
                       results(cases).replace("0 ignored", "1 ignored")):
            with self.subTest(output=output), self.assertRaises(ValueError):
                scale.verify(output, cases)

    def test_ignored_suites_and_live_listeners_are_separate(self):
        self.assertEqual({case for case in scale.PARTITION_POLICY if case.startswith("service_registration::")}, {
            "service_registration::sdk::node::fleet_node_drains_admitted_rpc_and_retires_registration",
            "service_registration::sdk::generated_client_follows_live_scale_out_and_withdrawal",
            "service_registration::sdk::managed_instances_share_one_boot_and_publish_independently",
            "service_registration::sdk::node::generated_clients_follow_lease_only_instances_and_expire_with_the_host",
            "service_registration::sdk::node::lease_shutdown_joins_node_and_reports_admitted_rpc_drain_timeout",
            "service_registration::sdk::node::workload_policy_renews_rejoins_and_fences_stale_clients",
            "service_registration::sdk::node::workload_group_rotates_both_directions_without_reopening_drained_slots",
            "service_registration::sdk::named::named_calls_share_pages_without_sharing_authority_or_blocking_other_dials",
            "service_registration::sdk::readers::independent_readers_verify_named_rpc_through_scale_and_fallback",
            "service_registration::sdk::rotation::caller_source_rejects_foreign_scopes_and_late_issuance",
            "service_registration::sdk::rotation::named_queue_bounds_waits_and_checks_credentials_after_admission",
            "service_registration::sdk::rotation::caller_rotation_and_revocation_preserve_admitted_work",
            "service_registration::sdk::invalid_declarations_leave_no_registration",
            "service_registration::sdk::malformed_frames_backpressure_and_ambiguous_timeout_never_replay",
            "service_registration::lost_publication_and_withdrawal_replies_preserve_one_boot",
            "service_registration::shutdown_during_publication_reconciles_before_releasing",
            "service_registration::concurrent_replacement_survives_late_withdrawal",
            "service_registration::a_fresh_listener_cannot_take_over_a_journaled_boot",
            "service_registration::revocation_stops_the_owner_and_retires_its_binding",
            "service_registration::unavailable_catalog_reports_unconfirmed_withdrawal",
            "service_registration::reissue_requires_an_uncommitted_request_and_unchanged_reservation",
            "service_registration::invalid_startup_never_publishes_a_binding",
            "service_registration::journal_write_failure_prevents_publication",
            "service_registration::application::named_watch_tracks_publication_and_withdrawal_but_does_not_authorize",
            "service_registration::application::relay::service_relay_scopes_pages_and_preserves_direct_rollback",
            "service_registration::application::untrusted_heartbeat_timestamp_stops_listener_and_withdraws_boot",
            "service_registration::application::admission_checks_readiness_identity_and_drains_before_withdrawal",
            "service_registration::application::drain_timeout_cancels_work_and_retires_only_the_service",
            "service_registration::application::invalid_application_identity_is_refused_before_publication",
            "service_registration::application::slow_verification_spares_capacity_and_rechecks_readiness",
            "service_registration::application::replacement_during_final_read_fences_an_authenticated_dial",
            "service_registration::application::revocation_during_shared_confirmation_never_dispatches",
            "service_registration::application::shadow_verifies_each_phase_and_rollback_rejects_inflight_reads",
            "service_registration::application::shadow_batch_rechecks_authority_and_never_admits_a_reused_process",
            "service_registration::application::shadow_replacement_disables_sharing_without_dispatch",
            "service_registration::application::failed_shadow_read_falls_back_only_in_its_own_catalog",
            "service_registration::application::denial_and_dial_timeout_do_not_admit_work",
            "service_registration::application::lost_heartbeat_reply_recovers_without_a_catalog_revision",
            "service_registration::application::crashed_service_expires_and_a_late_commit_cannot_revive_it",
            "service_registration::application::replacement_rejects_the_interrupted_process_heartbeat",
            "service_registration::restart_retires_unconfirmed_boot_and_resumes_interrupted_cleanup",
            "service_registration::restart_fences_a_late_replacement_without_removing_the_predecessor",
            "service_registration::restart_rechecks_the_receipt_when_publication_beats_the_fence",
            "service_registration::restart_preserves_a_newer_boot_and_rejects_damaged_state",
        })
        for mode in ("targeted", "active", "interrupted"):
            self.assertIn(f"bootstrap::lifecycle::recovery::foca_{mode}_repair_preserves_writes_through_voter_replacement",
                          scale.MANAGED)
        self.assertIn("bootstrap::lifecycle::trust_rollout::foca_trust_rollout_preserves_quorum_across_sparse_partitions",
                      scale.MANAGED)
        self.assertIn("raft::catalog::range_directory::inventory::tests::inventory_rejects_unrooted_routes_and_missing_births",
                      scale.LIBRARY)
        self.assertIn("raft::discovery::listener::tests::renewal_backoff_polls_trust_and_rejects_revocation_before_the_next_write",
                      scale.LIBRARY)
        self.assertIn("raft::transport::tests::directory::fleet::targeted_authorizations_require_a_live_independent_poll",
                      scale.LIBRARY)
        self.assertIn("raft::catalog::range_directory::inventory::tests::inventory_walks_8192_groups_on_1000_nodes",
                      scale.INVENTORY)
        self.assertIn("raft::discovery::quorum_tests::live_owners_rotate_repair_and_remove",
                      scale.SCALE)
        self.assertIn("raft::discovery::service_owner_tests::issuer_tests::mixed_issuer_rotates_live_managed_and_service_listeners",
                      scale.LIBRARY)
        self.assertIn("raft::discovery::rollout::mixed_rollout_samples_cover_only_managed_neighbors_without_hotspots",
                      scale.LIBRARY)
        self.assertIn("raft::discovery::tests::late_resume_prefers_one_verified_wave_without_skipping_cold_ranks",
                      scale.LIBRARY)
        self.assertIn("raft::discovery::tests::final_resume_feed_repairs_a_single_gap_without_contacting_the_missing_peer",
                      scale.LIBRARY)
        self.assertIn("raft::discovery::tests::discovery_generation_budget_releases_only_expired_slots",
                      scale.LIBRARY)
        self.assertIn("raft::discovery::tests::staged_resume_yields_to_progress_but_cannot_starve_a_missing_peer",
                      scale.LIBRARY)
        self.assertIn("raft::discovery::tests::resumed_partitions_save_dials_only_while_distinct_peers_return",
                      scale.LIBRARY)
        self.assertIn("raft::discovery::quorum_tests::named_service_calls_rotate_through_repair_and_withdrawal",
                      scale.SCALE)
        self.assertIn("raft::discovery::service_owner_tests::watch_tests::watch_resynchronizes_after_overflow_while_selection_continues",
                      scale.SCALE)
        self.assertIn("raft::discovery::quorum_tests::thousand_live_owners_rotate_repair_and_remove",
                      scale.LOOPBACK)
        self.assertIn("raft::discovery::quorum_tests::targeted_fallback_rejoins_after_managed_voter_loss",
                      scale.SCALE)
        self.assertIn("raft::discovery::quorum_tests::thousand_targeted_fallback_rejoins_after_managed_voter_loss",
                      scale.FALLBACK_LOOPBACK)
        self.assertIn("raft::discovery::quorum_tests::partitioned_owners_repair_across_three_partitions",
                      scale.SCALE)
        self.assertIn("raft::discovery::quorum_tests::partitioned_owners_rejoin_after_managed_voter_loss",
                      scale.SCALE)
        self.assertEqual(scale.PARTITION_LOOPBACK, (
            "raft::discovery::quorum_tests::thousand_partitioned_owners_rotate_repair_and_remove",))
        self.assertEqual(scale.PARTITION_FALLBACK, (
            "raft::discovery::quorum_tests::thousand_partitioned_owners_rejoin_after_managed_voter_loss",))
        self.assertEqual(scale.REGISTERED_QUORUM, (
            "raft::discovery::quorum_tests::listener_registered_services_repair_across_seven_partitions",))
        self.assertIn("raft::discovery::quorum_tests::named_services_rejoin_with_repaired_voters",
                      scale.SCALE)
        self.assertEqual(scale.NAMED_REJOIN, (
            "raft::discovery::quorum_tests::thousand_named_services_and_voters_rejoin_across_seven_partitions",))

        self.assertEqual(scale.SERVICE_EXTENDED, (
            "raft::discovery::service_owner_tests::ten_thousand_service_owners_and_a_managed_boot",))

        def cargo(argv, **kwargs):
            names = [arg for arg in argv[argv.index("--") + 1:] if not arg.startswith("--")]
            return subprocess.CompletedProcess(argv, 0, results(names))

        for flags in ([], ["--reservations"], ["--quorum-loopback"], ["--quorum-loopback", "--reservations"],
                      ["--quorum-loopback", "--loopback"], ["--loopback"], ["--loopback", "--reservations"],
                      ["--extended-loopback"], ["--loopback", "--extended-loopback"]):
            args = ["discovery_scale.py", *flags]
            with patch("sys.argv", args), patch("subprocess.run", side_effect=cargo) as run, \
                    contextlib.redirect_stdout(io.StringIO()):
                scale.main()
            groups = [scale.PLACEMENT, scale.AVAILABILITY, scale.PARTITION_POLICY, scale.LIBRARY, scale.SCALE, scale.FLEET, scale.MANAGED,
                      scale.TRANSITIONS, scale.DISASTER]
            if set(flags) & {"--reservations", "--loopback", "--extended-loopback"}:
                groups.extend((scale.RESERVATIONS, scale.SERVICE_BINDINGS))
            if set(flags) & {"--quorum-loopback", "--loopback"}:
                groups.extend((scale.NAMED_RPC, scale.INVENTORY, scale.LOOPBACK, scale.MANAGED_LOOPBACK, scale.FALLBACK_LOOPBACK,
                               scale.PARTITION_LOOPBACK, scale.PARTITION_FALLBACK, scale.SERVICE_QUORUM,
                               scale.REGISTERED_QUORUM, scale.NAMED_REJOIN))
            if "--loopback" in flags:
                groups.append(scale.SERVICE_LOOPBACK)
            if "--extended-loopback" in flags:
                groups.append(scale.SERVICE_EXTENDED)
            self.assertEqual(len(run.call_args_list), len(groups))
            for call, group in zip(run.call_args_list, groups):
                argv = call.args[0]
                self.assertIn("--exact", argv)
                self.assertIn("--test-threads=1", argv)
                self.assertEqual(argv[-len(group):], list(group))
                if group == scale.FLEET:
                    self.assertEqual(argv[argv.index("--test")+1], "native_node")
                if group == scale.NAMED_RPC:
                    self.assertEqual(argv[argv.index("--test")+1], "native_raft_fleet_catalog")
                stream = group in (scale.NAMED_RPC, scale.RESERVATIONS, scale.SERVICE_BINDINGS, scale.SERVICE_QUORUM, scale.SERVICE_LOOPBACK,
                                   scale.REGISTERED_QUORUM, scale.NAMED_REJOIN, scale.SERVICE_EXTENDED, scale.INVENTORY,
                                   scale.LOOPBACK, scale.MANAGED_LOOPBACK, scale.FALLBACK_LOOPBACK,
                                   scale.PARTITION_LOOPBACK, scale.PARTITION_FALLBACK)
                self.assertEqual("--ignored" in argv, group == scale.SCALE or stream)
                self.assertEqual("--show-output" in argv, group == scale.PARTITION_POLICY)
                self.assertEqual("--nocapture" in argv, stream or group == scale.MANAGED)

    def test_second_managed_trial_must_pass_independently(self):
        def cargo(argv, **kwargs):
            names = [arg for arg in argv[argv.index("--") + 1:] if not arg.startswith("--")]
            return subprocess.CompletedProcess(argv, int(tuple(names) == scale.MANAGED_LOOPBACK),
                                               results(names))

        with patch("sys.argv", ["discovery_scale.py", "--quorum-loopback"]), \
                patch("subprocess.run", side_effect=cargo), contextlib.redirect_stdout(io.StringIO()), \
                self.assertRaises(subprocess.CalledProcessError):
            scale.main()

    def test_error_status_wins_over_output(self):
        failed = subprocess.CompletedProcess([], 1, results(scale.LIBRARY))
        with patch("subprocess.run", return_value=failed), contextlib.redirect_stdout(io.StringIO()), \
                self.assertRaises(subprocess.CalledProcessError):
            scale.run(("cellule", "--lib"), scale.LIBRARY)
