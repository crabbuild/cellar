# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Offline coverage for the fleet comparison. No guest or network required."""

import csv
import io
import json
import os
import subprocess
import tempfile
import unittest
from contextlib import redirect_stdout
from copy import deepcopy
from pathlib import Path

from cello import analyze as perf
from cello import services


def trial(spec):
    members = {}
    nodes = {}
    hot = spec["rotation"]
    for i, node in enumerate(perf.SERVERS):
        followers = sorted(set(perf.SERVERS) - {node})
        members[node] = {
            "state": "open",
            "epoch": 1,
            "ensemble": followers,
            "active": True,
        }
        nodes[node] = {
            "owned": 32 + int(i == hot),
            "pressured": False,
            "errors": 0,
            "replica_kib": dict.fromkeys(followers, 256),
        }
    rows = []
    for warm, seconds in [(True, 1), (False, 6)]:
        count = 60 if warm else 120
        owners = [0, 0, 0]
        owners[hot] = count
        rows.append(
            {
                "case": "serial",
                "clients": 1,
                "count": count,
                "warm": warm,
                "seconds": seconds,
                "rps": count / seconds,
                "p50_ms": 2,
                "p95_ms": 3,
                "p99_ms": 4,
                "max_ms": 5,
                "remote": 0,
                "by_owner": owners,
            }
        )
    rows.append({"verified_entities": 97, "final_counts": [1] * 96 + [181]})
    sample = {
        "members": members,
        "interval": 7,
        "busy": 99,
        "load1": 44,
        "disk_mbps": 10,
        "other_cores": 8,
        "swapout_mib": 150,
    }
    return {
        "spec": spec,
        "nodes": nodes,
        "initial": deepcopy(members),
        "end": deepcopy(members),
        "rows": rows,
        "samples": [sample],
    }


class ServiceComparison(unittest.TestCase):
    def setUp(self):
        self.meta = dict(suite="services", transport="default", seconds=6, clients=24, jobs=48)

    def test_no_cello_filesystem_and_no_duplicate_jobs(self):
        specs = list(services.plan(services.SERVICES, [1, 16], 2))
        self.assertEqual(len({services.filename(s) for s in specs}), len(specs))
        self.assertEqual(len(specs), 28)
        for s in specs:
            if s["primitive"] == "fs":
                self.assertEqual(s["engine"], "candidate")
            if s["primitive"] in ("workflow", "queue"):
                self.assertEqual(s["width"], 1)

    def test_service_transport_applies_to_both_engines_and_preserves_order(self):
        defaults = list(services.plan(["queue", "kv"], [1], 2))
        for transport in ("http", "stream"):
            self.assertEqual(
                list(services.plan(["queue", "kv"], [1], 2, transport)),
                [dict(spec, mode=transport) for spec in defaults],
            )
        with self.assertRaisesRegex(ValueError, "transport"):
            list(services.plan(["kv"], [1], 2, "unknown"))

    def test_classify_failures_without_copying_request_details(self):
        err = subprocess.CalledProcessError(2, ["ssh", "guest"], stderr="private response")
        self.assertEqual(services.failure_category(err), "guest command failed (exit 2)")
        err.stderr += " 503 cell request limit reached"
        self.assertEqual(services.failure_category(err), "cell request limit reached")
        err = subprocess.CalledProcessError(28, ["curl", "private endpoint"])
        self.assertEqual(services.failure_category(err), "RustFS request failed (curl 28)")

    def test_failed_service_retains_samples_and_sanitized_node_signals(self):
        stopped = []

        class Lab:
            def guest(self, node, command):
                stopped.append((node, command))

        def signals(lab, node, bucket):
            self.assertEqual(len(stopped), 3)
            if node == "n1":
                raise subprocess.CalledProcessError(1, ["ssh", "private endpoint"])
            return {"fenced": 1}

        spec = next(services.plan(["kv"], [1], 1))
        samples = [{"swapout_mib": 42}]
        error = subprocess.CalledProcessError(2, ["ssh"], stderr="DurabilityUnproven private data")
        result = services.failed_trial(Lab(), spec, error, samples, signals)
        self.assertEqual(result["failure"], "DurabilityUnproven")
        self.assertEqual(result["samples"], samples)
        self.assertEqual(result["health_signals"], {"n1": None, "n2": {"fenced": 1}, "n3": {"fenced": 1}})
        self.assertNotIn("private", json.dumps(result))
        self.assertEqual(stopped, [(n, "bash node.sh stop fleet-kv-0-1-candidate") for n in perf.SERVERS])

    def storage_trial(self):
        spec = next(services.plan(["sql"], [16], 1))
        data = trial(spec)
        for node in data["nodes"].values():
            node["owned"] = 32
            gates = {k: dict(accepted=n, rejected=0, released_outputs=n, refused_outputs=0)
                     for k, n in (("bucket", 0), ("fleet", 96), ("unknown", 0))}
            node["decisions"] = {"default": gates}
        data["rows"] = [
            dict(phase=phase, warm=warm, width=16, requests=96, clients=24, seconds=6,
                 rps=16, ops=256, p50_ms=1, p95_ms=2, p99_ms=3, max_ms=4)
            for phase in ("write", "read") for warm in (True, False)
        ] + [dict(primitive="sql", verified=96, versions=[2] * 96)]
        return data, spec

    def test_transaction_rate_is_distinct_from_operation_rate(self):
        data, spec = self.storage_trial()
        phases, _ = services.validate(data, spec, self.meta)
        self.assertEqual(len(phases), 2)
        phases[0]["ops"] += 1
        with self.assertRaisesRegex(ValueError, "measurement"):
            services.validate(data, spec, self.meta)
        phases[0]["ops"] -= 1
        data["nodes"]["n3"]["decisions"]["default"]["fleet"]["released_outputs"] -= 1
        with self.assertRaisesRegex(ValueError, "proof mismatch"):
            services.validate(data, spec, self.meta)

    def test_larger_cell_sets_keep_disjoint_clients_and_per_owner_proofs(self):
        for cells in (192, 384):
            data, spec = self.storage_trial()
            meta = dict(self.meta, cells=cells, clients=cells)
            for row in data["rows"][:-1]:
                row["clients"] = cells
                for key in ("requests", "rps", "ops"):
                    row[key] *= cells // 96
            data["rows"][-1].update(verified=cells, versions=[2] * cells)
            for node in data["nodes"].values():
                node["owned"] = cells // 3
                node["decisions"]["default"]["fleet"].update(
                    accepted=cells, released_outputs=cells)
            services.validate(data, spec, meta)
            with self.assertRaisesRegex(ValueError, "strides"):
                services.validate(data, spec, dict(meta, clients=cells - 1))
            data["rows"][-1]["versions"][:2] = [1, 3]
            with self.assertRaisesRegex(ValueError, "write proof mismatch"):
                services.validate(data, spec, meta)

    def test_paired_depth_requires_matching_launch_and_native_observation(self):
        for engine in ("candidate", "cello"):
            data, spec = self.storage_trial()
            spec.update(mode="stream", engine=engine)
            meta = dict(self.meta, transport="stream", paired_depth=2)
            for node in data["nodes"].values():
                node["paired_launch"] = "stream 2"
                if engine == "candidate":
                    node.update(transport="stream", observed_pipeline=2)
            services.validate(data, spec, meta)
            for invalid in (dict(transport="default"), dict(paired_depth=3), dict(candidate_pipeline=4)):
                with self.assertRaisesRegex(ValueError, "paired stream"):
                    services.validate(data, spec, {**meta, **invalid})
            with self.assertRaisesRegex(ValueError, "paired launch"):
                services.validate(data, spec, dict(meta, paired_depth=None))
            node = data["nodes"]["n3"]
            node["paired_launch"] = "stream 4"
            with self.assertRaisesRegex(ValueError, "paired launch"):
                services.validate(data, spec, meta)
            if engine == "candidate":
                node["paired_launch"] = "stream 2"
                for observed in (None, 4):
                    node["observed_pipeline"] = observed
                    with self.assertRaisesRegex(ValueError, "observed pipeline"):
                        services.validate(data, spec, meta)

    def test_read_proofs_cannot_make_up_a_missing_write_proof(self):
        data, spec = self.storage_trial()
        meta = dict(self.meta, write_boundary=True)
        with self.assertRaisesRegex(ValueError, "write boundary"):
            services.validate(data, spec, meta)
        data["write_versions"] = list(data["rows"][-1]["versions"])
        data["write_decisions"] = {n: deepcopy(v["decisions"]) for n, v in data["nodes"].items()}
        final = data["nodes"]["n2"]["decisions"]["default"]["fleet"]
        final.update(accepted=128, released_outputs=128)
        services.validate(data, spec, meta)
        with self.assertRaisesRegex(ValueError, "proof mismatch"):
            services.validate(data, spec, self.meta)
        for field, value, error in (
            ("released_outputs", 95, "proof mismatch"),
            ("released_outputs", 97, "proof mismatch"),
            ("rejected", 1, "invalid fleet"),
            ("accepted", 129, "regressed"),
        ):
            bad = deepcopy(data)
            bad["write_decisions"]["n2"]["default"]["fleet"][field] = value
            with self.assertRaisesRegex(ValueError, error):
                services.validate(bad, spec, meta)
        final["refused_outputs"] = 1
        with self.assertRaisesRegex(ValueError, "invalid fleet"):
            services.validate(data, spec, meta)
        data["write_versions"][0] += 1
        with self.assertRaisesRegex(ValueError, "write boundary"):
            services.validate(data, spec, meta)

    def test_creation_is_not_completion(self):
        for kind, phase, width in (("queue", "enqueue", 8), ("workflow", "create", 1)):
            spec = list(services.plan([kind], [1], 1))[1]
            data = trial(spec)
            data["rows"] = [
                dict(phase=phase, warm=False, width=width, requests=48, clients=24, seconds=2,
                     rps=24, ops=24 * width, p50_ms=1, p95_ms=2, p99_ms=3, max_ms=4),
                dict(primitive=kind, verified=48 * width, through_verification_s=3),
            ]
            services.validate(data, spec, self.meta)
            timed = dict(self.meta, verification_latency=True)
            data["rows"][-1]["verification"] = dict(p50_ms=20, p95_ms=30, p99_ms=40, max_ms=50)
            services.validate(data, spec, timed)
            for metric, value in (("max_ms", 3001), ("p50_ms", 0.5), ("p95_ms", 41)):
                bad = deepcopy(data)
                bad["rows"][-1]["verification"][metric] = value
                with self.assertRaisesRegex(ValueError, "verification latency"):
                    services.validate(bad, spec, timed)
            data["rows"][-1]["verified"] -= 1
            with self.assertRaisesRegex(ValueError, "unverified"):
                services.validate(data, spec, self.meta)

    def test_lead_requires_matched_rates_and_tails_including_verification(self):
        a = dict(ops=200, verified_per_s=100, p50_ms=1, p95_ms=2, p99_ms=3,
                 verified_p50_ms=20, verified_p95_ms=30, verified_p99_ms=40)
        b = dict(ops=175, verified_per_s=90, p50_ms=2, p95_ms=3, p99_ms=4,
                 verified_p50_ms=25, verified_p95_ms=35, verified_p99_ms=45)
        self.assertEqual(services.compare_pairs({0: a}, {0: b}, 1)[1], [])
        for k in b:
            self.assertEqual(services.compare_pairs({0: {**a, k: b[k]}}, {0: b}, 1)[1], [k])
        self.assertTrue(services.compare_pairs({0: a}, {1: b}, 1)[1])
        self.assertTrue(services.compare_pairs({0: a}, {0: b, 1: b}, 2)[1])

    def test_target_excludes_batches_and_requires_both_operations(self):
        rows = [
            dict(engine="candidate", primitive=kind, phase=phase,
                 operations_per_request=1, ops=5001)
            for kind in ("sql", "kv") for phase in ("read", "write")
        ]
        with redirect_stdout(io.StringIO()):
            self.assertTrue(services.check_target(rows, 1, 5000))
            self.assertFalse(services.check_target(rows, 2, 5000))
            rows[-1]["ops"] = 5000
            self.assertFalse(services.check_target(rows, 1, 5000))
            rows[-1].update(ops=80000, operations_per_request=16)
            self.assertFalse(services.check_target(rows, 1, 5000))


class FleetComparison(unittest.TestCase):
    def setUp(self):
        self.plan = perf.schedule(1, "serial")
        self.meta = {"plan": self.plan, "cycles": 1, "suite": "serial", "seconds": 6}
        self.meta["guests"] = {
            n: {"vcpus": 2, "memory_kib": 3998400, "disk_bytes": 20 * 2**30}
            for n in (*perf.SERVERS, "n4")
        }
        self.spec = self.plan[0]
        self.data = trial(self.spec)

    def test_balanced_order_and_unique_trials(self):
        plan = perf.schedule(2, "full")
        self.assertEqual(len({t["id"] for t in plan}), 30)
        self.assertEqual(len(self.plan), 9)
        for mode, engines in [
            ("http", ["baseline", "candidate", "cello"]),
            ("default", ["candidate", "cello"]),
        ]:
            groups = [
                [
                    t["engine"]
                    for t in plan
                    if (t["mode"], t["cycle"], t["rotation"]) == (mode, cycle, r)
                ]
                for cycle in (0, 1)
                for r in range(3)
            ]
            for first, second in zip(groups[:3], groups[3:]):
                self.assertCountEqual(first, engines)
                self.assertEqual(first, second[::-1])
            if mode == "http":
                for position in zip(*groups[:3]):
                    self.assertCountEqual(position, engines)

    def test_selected_transport_preserves_order(self):
        default = [r for r in perf.schedule(2, "full") if r["mode"] == "default"]
        self.assertEqual(perf.schedule(2, "full", "default"), default)
        self.assertEqual(perf.schedule(2, "serial", "default"), default)
        http = [r for r in perf.schedule(2, "full") if r["mode"] == "http"]
        self.assertEqual(perf.schedule(2, "full", "http"), http)
        self.assertEqual(
            perf.schedule(2, "full", "stream"),
            [
                {**r, "mode": "stream", "id": r["id"].replace("-http-", "-stream-")}
                for r in http
            ],
        )
        with self.assertRaisesRegex(ValueError, "transport"):
            perf.schedule(1, "full", "unknown")

    def test_primitive_must_match_client_audit(self):
        for primitive in ("kv", "sql"):
            meta = dict(self.meta, primitive=primitive)
            data = trial(self.spec)
            with self.assertRaisesRegex(ValueError, "primitive"):
                perf.validate(data, self.spec, meta)
            data["rows"][-1]["primitive"] = primitive
            perf.validate(data, self.spec, meta)
            data["rows"][-1]["primitive"] = "sql" if primitive == "kv" else "kv"
            with self.assertRaisesRegex(ValueError, "primitive"):
                perf.validate(data, self.spec, meta)

    def test_native_output_proofs_cover_each_owners_writes(self):
        def gate(n):
            return dict(accepted=n, rejected=0, released_outputs=n, refused_outputs=0)

        for i, node in enumerate(perf.SERVERS):
            self.data["nodes"][node]["decisions"] = {
                "default": dict(fleet=gate(212 if i == 0 else 31), bucket=gate(1), unknown=gate(0))
            }
        perf.validate(self.data, self.spec, self.meta)
        for source, field, value in (
            ("fleet", "released_outputs", 211),
            ("bucket", "rejected", 1),
            ("unknown", "accepted", 1),
            ("fleet", "accepted", 0),
        ):
            data = deepcopy(self.data)
            data["nodes"]["n1"]["decisions"]["default"][source][field] = value
            with self.assertRaisesRegex(ValueError, "n1 proof"):
                perf.validate(data, self.spec, self.meta)

    def test_guest_launch_settings(self):
        script = Path(perf.__file__).with_name("node.sh").resolve()
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "keys").write_text("endpoint=http://localhost\n")
            for engine in ("baseline", "candidate", "cello"):
                executable = root / engine
                executable.write_text(
                    '#!/bin/bash\necho "$CELLULE_PERF_LOG_TRANSPORT,$CELLO_LOG_TRANSPORT,'
                    '$CELLO_LOG_PIPELINE,$CELLO_LOG_WINDOW"\n'
                )
                executable.chmod(0o700)
                for mode in ("http", "stream", "default"):
                    bucket = f"{engine}-{mode}"
                    observed = subprocess.check_output(
                        ["bash", script, engine, bucket, "n1", "127.0.0.1", mode],
                        cwd=root,
                        env={"HOME": folder, "PATH": os.defpath},
                        text=True,
                    )
                    expected = ",,," if mode == "default" else f"{mode},{mode},4,0"
                    self.assertEqual(observed.strip(), expected)

    def test_paired_stream_depth_reaches_both_engines(self):
        script = Path(perf.__file__).with_name("node.sh").resolve()
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "keys").write_text("endpoint=http://localhost\n")
            for engine in ("candidate", "cello"):
                executable = root / engine
                executable.write_text(
                    '#!/bin/bash\necho "$CELLULE_PERF_LOG_PIPELINE,$CELLO_LOG_PIPELINE,$CELLO_LOG_WINDOW"\n'
                )
                executable.chmod(0o700)
                for depth in (1, 2, 4, 8):
                    bucket = f"{engine}-{depth}"
                    observed = subprocess.check_output(
                        ["bash", script, engine, bucket, "n1", "127.0.0.1", "stream", str(depth)],
                        cwd=root, env={"HOME": folder, "PATH": os.defpath}, text=True,
                    )
                    self.assertEqual(observed.strip(), f"{depth},{depth},0")
                    self.assertEqual((root / f"{bucket}.pipeline").read_text().strip(), f"stream {depth}")

    def test_stream_report_requires_matching_settings(self):
        plan = perf.schedule(1, "serial", "stream")
        meta = dict(self.meta, transport="stream", plan=plan)
        with tempfile.TemporaryDirectory() as folder, redirect_stdout(io.StringIO()):
            out = Path(folder)
            (out / "manifest.json").write_text(json.dumps(meta))
            for spec in plan:
                data = trial(spec)
                if spec["engine"] != "cello":
                    with self.assertRaisesRegex(ValueError, "transport"):
                        perf.validate(data, spec, meta)
                    for node in data["nodes"].values():
                        node["transport"] = "stream"
                (out / (spec["id"] + ".json")).write_text(json.dumps(data))
            (out / "checksums.json").write_text(
                json.dumps({p.name: perf.checksum(p) for p in out.glob("*.json")})
            )
            perf.report(out)
            with (out / "summary.csv").open() as stream:
                pairs = [
                    (r["mode"], r["reference"], r["pairs"])
                    for r in csv.DictReader(stream)
                ]
            self.assertCountEqual(
                pairs, [("stream", "baseline", "3"), ("stream", "cello", "3")]
            )
        candidate = plan[1]
        data = trial(candidate)
        for node in data["nodes"].values():
            node.update(transport="stream", pipeline=8)
        with self.assertRaisesRegex(ValueError, "stream pipeline"):
            perf.validate(data, candidate, dict(meta, candidate_pipeline=8))

    def test_pipeline_sweep_only_changes_the_candidate(self):
        self.meta["candidate_pipeline"] = 8
        perf.validate(self.data, self.spec, self.meta)
        candidate = self.plan[1]
        data = trial(candidate)
        with self.assertRaisesRegex(ValueError, "pipeline"):
            perf.validate(data, candidate, self.meta)
        for node in data["nodes"].values():
            node["pipeline"] = 8
        perf.validate(data, candidate, self.meta)
        data["nodes"]["n3"]["pipeline"] = 4
        with self.assertRaisesRegex(ValueError, "pipeline"):
            perf.validate(data, candidate, self.meta)

    def test_matched_pipeline_checks_observed_depth(self):
        for mode in ("http", "stream"):
            spec = perf.schedule(1, "serial", mode)[1]
            meta = dict(self.meta, transport=mode)
            data = trial(spec)
            for node in data["nodes"].values():
                node.update(transport=mode, observed_pipeline=4)
            perf.validate(data, spec, meta)
            data["nodes"]["n2"]["observed_pipeline"] = 8
            with self.assertRaisesRegex(ValueError, "observed pipeline"):
                perf.validate(data, spec, meta)
        data = trial(self.plan[1])
        for node in data["nodes"].values():
            node.update(pipeline=8, observed_pipeline=None)
        with self.assertRaisesRegex(ValueError, "observed pipeline"):
            perf.validate(data, self.plan[1], dict(self.meta, candidate_pipeline=8))

    def test_rejects_bad_evidence(self):
        for message, path, value in [
            ("epoch", ("end", "n2", "epoch"), 2),
            ("membership", ("samples", 0, "members", "n1", "ensemble"), ["n2"]),
            ("follower", ("nodes", "n2", "replica_kib", "n3"), 0),
            ("ownership", ("nodes", "n1", "owned"), 32),
            ("unhealthy", ("nodes", "n1", "errors"), 1),
            ("phases", ("rows", 0, "warm"), False),
            ("throughput", ("rows", 1, "rps"), 500),
            ("throughput", ("rows", 1, "seconds"), 1),
            ("latency", ("rows", 1, "p99_ms"), 1),
            ("hot owner", ("rows", 1, "by_owner"), [0, 120, 0]),
            ("forwarding", ("rows", 1, "remote"), 50),
            ("audit", ("rows", -1, "final_counts", -1), 121),
            ("host", ("samples",), []),
        ]:
            with self.subTest(path=path):
                data = deepcopy(self.data)
                target = data
                for key in path[:-1]:
                    target = target[key]
                target[path[-1]] = value
                with self.assertRaisesRegex(ValueError, message):
                    perf.validate(data, self.spec, self.meta)

    def test_paired_ratios_before_medians(self):
        rows = []
        for spec in perf.schedule(1, "full"):
            rates = {
                "baseline": [10, 100, 1000],
                "candidate": [200, 100, 3000],
                "cello": [10, 10, 10],
            }
            rate = rates[spec["engine"]][spec["rotation"]]
            if spec["mode"] == "default" and spec["engine"] == "cello":
                rate *= 2
            rows.append(
                dict(
                    **spec, case="serial", rps=rate, p50_ms=0.1, p95_ms=0.2,
                    p99_ms=1000 / rate, other_cores=6
                )
            )
        report = {(r["mode"], r["reference"]): r for r in perf.summarize(rows)}
        matched = report["http", "baseline"]
        self.assertEqual(matched["paired_rps_ratio"], 3)
        self.assertEqual(matched["paired_p99_ratio"], 1 / 3)
        self.assertEqual(matched["paired_p50_ratio"], 1)
        self.assertEqual(matched["paired_p95_ratio"], 1)
        self.assertEqual(matched["wins_rps_and_p99"], 2)
        self.assertEqual(report["http", "cello"]["paired_rps_ratio"], 20)
        self.assertEqual(report["default", "cello"]["paired_rps_ratio"], 10)

    def test_report_is_reproducible_and_keeps_loaded_trials(self):
        with tempfile.TemporaryDirectory() as folder, redirect_stdout(io.StringIO()):
            out = Path(folder)
            (out / "manifest.json").write_text(json.dumps(self.meta))
            for spec in self.plan:
                (out / (spec["id"] + ".json")).write_text(json.dumps(trial(spec)))
            (out / "checksums.json").write_text(
                json.dumps({p.name: perf.checksum(p) for p in out.glob("*.json")})
            )
            perf.report(out)
            with (out / "trials.csv").open() as stream:
                rows = list(csv.DictReader(stream))
            self.assertEqual(len(rows), 9)
            self.assertTrue(
                all(r["warm"] == "False" and float(r["other_cores"]) == 8 for r in rows)
            )
            self.assertAlmostEqual(float(rows[0]["rps_per_vcpu"]), 20 / 6)
            summary = (out / "summary.csv").read_bytes()
            perf.report(out)
            self.assertEqual(summary, (out / "summary.csv").read_bytes())
            raw = out / (self.spec["id"] + ".json")
            raw.write_text(raw.read_text() + " ")
            with self.assertRaisesRegex(ValueError, "changed"):
                perf.report(out)
            raw.unlink()
            with self.assertRaises(FileNotFoundError):
                perf.report(out)


if __name__ == "__main__":
    unittest.main()
