# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

from itertools import product
import threading
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import MagicMock, patch

import primitive_guest_lifecycle_probe as probe


class GuestLifecycleProbeTests(unittest.TestCase):
    def exercise(self, final, held_exit=52, *, deployment=None, bad_profile=None, bad_profile_after=None):
        deployment = deployment or probe.DEPLOYMENT
        started = threading.Event()
        killed = threading.Event()
        held_deadline = []
        history = "probe/" + "a" * 32 + "/" + "b" * 32
        processes = [{"id": f"{slot}" * 64} for slot in range(3)]
        groups = [{"history": scoped, "voters": [1, 2, 3], "cells": deployment["occupancy"]}
                  for scoped in (history, "sql/" + "c" * 32 + "/" + "d" * 32)]
        profile_slots = []
        added = {}

        class Platform:
            def control_voter(self, action, slot, process):
                assert (action, slot, process) == ("kill", 1, processes[1]["id"])
                assert started.is_set()
                killed.set()
                return {"process": process, "exit_code": 137}

        def request(_, slot, path, *, method="GET", observer=False, payload=None, deadline=None):
            after = killed.is_set()
            if observer:
                if path == "/observe":
                    profile_slots.append((slot, after))
                    assert not after or slot != 1
                    view = {"slot": slot, "mode": deployment["namespace"], "image": deployment["image"],
                            "minimum": deployment["minimum"], "groups": groups}
                    override = bad_profile_after if after else bad_profile
                    return 0, 200, {**view, **(override or {})} if slot == 2 else view
                assert path == "/observe/lifecycle-owner"
                assert not after or slot != 1
                return 0, 200, {"slot": slot, "history": history, "member": slot + 1,
                                "leader": 1 if after else 2, "term": 2 if after else 1,
                                "applied": 8 if after else 7, "cells": deployment["occupancy"], "ready": True}
            if path == "/lifecycle/hold":
                assert slot == 1 and method == "POST"
                assert deadline is not None
                held_deadline.append(deadline)
                started.set()
                assert killed.wait(2)
                return held_exit, None, None
            if path == "/lifecycle/ready":
                assert slot == (0 if after else 1)
                return 0, 200, not after and started.wait(1)
            if path == "/lifecycle/neighbor":
                assert slot == 0 and method == "POST" and started.is_set() and not after
                assert deadline == held_deadline[0]
                return 0, 200, "held"
            if path == "/lifecycle/state":
                return 0, 200, final if after else probe.EMPTY
            if path == "/peer-cells/one":
                assert (after and method == "GET" and slot == 0
                        or not after and method == "POST" and slot == 2
                        and payload == {"id": "peer", "delta": 5})
                return 0, 200, {"count": 5, "writes": 1}
            if path in ("/cells/two", "/peer-cells/two"):
                assert deployment["occupancy"] == 2
                if method == "POST":
                    expect = (1, 7) if path == "/cells/two" else (2, 9)
                    assert not after and not started.is_set()
                    assert (slot, payload["delta"]) == expect and payload["id"] == "other"
                    assert path not in added
                    added[path] = {"count": expect[1], "writes": 1}
                else:
                    assert after and slot == 0
                return 0, 200, added[path]
            raise AssertionError(path)

        record = {}
        with patch.object(probe, "request", request):
            probe.exercise(Platform(), processes, record, deployment)
        self.assertEqual(profile_slots, [(0, False), (1, False), (2, False), (0, True), (2, True)])
        return record

    def test_pairs_selected_owner_kill_with_higher_term_and_exact_readback(self):
        record = self.exercise(probe.PARKED)
        self.assertEqual(record["kill"]["exit_code"], 137)
        self.assertEqual(record["successor"]["term"], 2)
        self.assertEqual(record["held_transport_exit"], 52)
        self.assertEqual(record["state"], probe.PARKED)

    def test_all_storage_profiles_prove_exact_occupancy_and_preserve_extra_cells(self):
        for namespace, image, minimum, occupancy in product(
            ("managed", "unmanaged"), ("materialized", "extents"), ("quorum", "s3"), (1, 2),
        ):
            with self.subTest(namespace=namespace, image=image, minimum=minimum, occupancy=occupancy):
                deployment = {**probe.DEPLOYMENT, "namespace": namespace, "image": image,
                              "minimum": minimum, "occupancy": occupancy}
                record = self.exercise(probe.PARKED, deployment=deployment)
                self.assertEqual([group["cells"] for group in record["groups"]], [occupancy] * 2)
                self.assertEqual(record["additional_states"], {} if occupancy == 1 else {
                    "/cells/two": {"count": 7, "writes": 1},
                    "/peer-cells/two": {"count": 9, "writes": 1},
                })

    def test_rejects_mismatched_voter_profile_before_starting_the_held_call(self):
        with self.assertRaisesRegex(probe.RunnerError, "selected guest deployment"):
            self.exercise(probe.PARKED, bad_profile={"minimum": "s3"})

    def test_rejects_a_missing_second_group_before_the_fault(self):
        with self.assertRaisesRegex(probe.RunnerError, "both occupied RF3 groups"):
            self.exercise(probe.PARKED, bad_profile={"groups": []})

    def test_rejects_a_surviving_voter_with_changed_group_identity(self):
        changed = [{"history": prefix + "/" + "e" * 32 + "/" + "f" * 32,
                    "voters": [1, 2, 3], "cells": 1} for prefix in ("probe", "sql")]
        with self.assertRaisesRegex(probe.RunnerError, "different group histories"):
            self.exercise(probe.PARKED, bad_profile_after={"groups": changed})

    def test_refuses_a_missing_post_checkpoint_write(self):
        with self.assertRaisesRegex(probe.RunnerError, "lost a checkpoint"):
            self.exercise({**probe.PARKED, "neighbor": None})

    def test_refuses_a_timeout_as_evidence_of_transport_loss(self):
        with self.assertRaisesRegex(probe.RunnerError, "did not lose its response"):
            self.exercise(probe.PARKED, held_exit=28)

    def test_public_request_uses_the_remaining_budget_and_refuses_expiry(self):
        platform = MagicMock()
        platform.address.return_value = "127.0.0.1:8080"
        platform.lab.guest.return_value = (0, b"true\n200", b"")
        with patch.object(probe.time, "monotonic", return_value=10):
            self.assertEqual(probe.request(platform, 0, "/lifecycle/ready", deadline=10.125),
                             (0, 200, True))
            command, = platform.lab.guest.call_args.args
            self.assertIn("--max-time 0.125", command)
            with self.assertRaisesRegex(probe.RunnerError, "lifecycle request budget expired"):
                probe.request(platform, 0, "/lifecycle/ready", deadline=10)
            self.assertEqual(platform.lab.guest.call_count, 1)

    def test_dispatch_keeps_runtime_selection_through_verified_mount(self):
        digest = "a" * 64
        revision = "b" * 40
        for runtime, feature in probe.GUEST_FEATURES.items():
            with self.subTest(runtime=runtime), TemporaryDirectory() as directory:
                root = Path(directory).resolve()
                report = root / "report"
                private = root / "private"
                artifact = {"path": "application.tar", "sha256": digest}
                package = {"verified application member": b"loaded"}
                image = f"sha256:{digest}"
                argv = ["probe", "--runtime", runtime, "--image", image, "--colima-profile", "lab",
                        "--colima-home", str(root), "--report", str(report), "--private", str(private),
                        "--image-storage", "extents", "--minimum", "s3", "--namespace", "managed",
                        "--occupancy", "2"]
                with (
                    patch("sys.argv", argv),
                    patch.object(probe, "source_revision", return_value=(revision, False)),
                    patch.object(probe, "source_manifest", return_value={
                        "tools/multi-raft/primitive_guest_lifecycle_probe.py":
                            probe.hashlib.sha256(Path(probe.__file__).read_bytes()).hexdigest(),
                    }) as manifest,
                    patch.object(probe, "Colima") as lab,
                    patch.object(probe, "preflight", return_value={"voter": digest}) as preflight,
                    patch.object(probe, "stage_verified_guest", return_value=(artifact, package)) as stage,
                    patch.object(probe, "allocate_guest_run", return_value="/guest"),
                    patch.object(probe, "Docker") as docker,
                ):
                    platform = docker.return_value
                    platform.deploy.side_effect = probe.RunnerError("stop before running containers")
                    platform.stop.return_value = {}
                    platform.journal_path = private / "journal.jsonl"
                    platform.secret_values.return_value = []
                    self.assertEqual(probe.main(), 1)
                self.assertEqual(preflight.call_args.kwargs, {"runtime": runtime, "feature": feature,
                                                             "guest_storage_retry": True})
                manifest.assert_called_once_with(revision=revision)
                self.assertEqual(stage.call_args.args, (*preflight.call_args.args[:2], report, revision,
                                                       preflight.call_args.args[3], runtime))
                self.assertIs(docker.call_args.args[0], lab.return_value)
                self.assertEqual(docker.call_args.args[4], "managed")
                self.assertEqual(docker.call_args.args[5], {
                    **probe.DEPLOYMENT, "feature": feature, "namespace": "managed",
                    "image": "extents", "minimum": "s3", "occupancy": 2,
                })
                self.assertEqual(docker.call_args.kwargs, {"package_files": package, "runtime": runtime})
