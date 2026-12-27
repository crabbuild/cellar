# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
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

    def test_guest_launch_settings(self):
        script = Path(perf.__file__).with_name("node.sh").resolve()
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "keys").write_text("endpoint=http://localhost\n")
            for engine in ("baseline", "candidate", "cello"):
                executable = root / engine
                executable.write_text(
                    '#!/bin/bash\necho "$CELLAR_PERF_LOG_TRANSPORT,$CELLO_LOG_TRANSPORT,'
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
                dict(**spec, case="serial", rps=rate, p99_ms=1000 / rate, other_cores=6)
            )
        report = {(r["mode"], r["reference"]): r for r in perf.summarize(rows)}
        matched = report["http", "baseline"]
        self.assertEqual(matched["paired_rps_ratio"], 3)
        self.assertEqual(matched["paired_p99_ratio"], 1 / 3)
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
