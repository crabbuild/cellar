# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

from itertools import product
import json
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


class GuestAlarmProbeTests(unittest.TestCase):
    NOW = 1_800_000_000_000
    DUE = NOW + probe.ALARM_DELAY_MS
    HISTORY = "probe/" + "a" * 32 + "/" + "b" * 32
    PROCESSES = [{"id": str(slot) * 64} for slot in range(3)]
    ATTEMPTS = {"one": "e" * 32, "two": "f" * 32}
    SCOPE = {"one": "StorageProbe:" + "c" * 64, "two": "StorageProbe:" + "d" * 64}

    def exercise(self, *, initial_owner=0, wrong_events=None, late_successor=False,
                 transfer_status=202, still_armed=False):
        platform = MagicMock()
        phase = {"owner": initial_owner, "term": 1, "now": self.NOW, "killed": False,
                 "witnessed": False, "sink_reads": 0, "state_reads": 0}
        record = {"voters": self.PROCESSES}
        groups = [{"history": scoped, "voters": [1, 2, 3], "cells": 2}
                  for scoped in (self.HISTORY, "sql/" + "9" * 32 + "/" + "8" * 32)]
        cancelled, armed = set(), set()
        requests = []
        witness = {"name": "one", "scope": self.SCOPE["one"], "attempt": self.ATTEMPTS["one"],
                   "scheduled_ms": self.DUE, "slot": 2}

        def wall_clock(command, *, timeout):
            self.assertEqual((command, timeout), ("date +%s%3N", probe.OWNER_SAMPLE_SECONDS))
            return f"{phase['now']}\n"

        def kill(action, slot, process):
            self.assertEqual((action, slot, process), ("kill", 1, self.PROCESSES[1]["id"]))
            self.assertEqual((armed, cancelled), ({"one", "two"}, {"two"}))
            phase.update(killed=True, owner=2, term=phase["term"] + 1, now=self.NOW + 2_000)
            return {"process": process, "exit_code": 137}

        def request(_, slot, path, *, method="GET", observer=False, payload=None, deadline=None):
            requests.append((slot, path, method, observer, phase["killed"], phase["witnessed"]))
            if phase["killed"]:
                self.assertNotEqual(slot, 1)
                self.assertTrue(phase["witnessed"] or observer, "public ingress resumed before callback witness")
            if path == "/observe":
                self.assertTrue(observer)
                return 0, 200, {"slot": slot, "mode": "unmanaged", "image": "materialized",
                                "minimum": "quorum", "groups": groups}
            if path == "/observe/lifecycle-owner":
                self.assertTrue(observer)
                if phase["killed"] and slot == 2 and phase["sink_reads"] == 0:
                    phase["now"] = self.DUE if late_successor else self.NOW + 3_000
                return 0, 200, {"slot": slot, "history": self.HISTORY, "member": slot + 1,
                                "leader": phase["owner"] + 1, "term": phase["term"], "cells": 2,
                                "applied": 8 if phase["killed"] else 7, "ready": slot == phase["owner"]}
            if path == "/observe/alarm-leader-transfer":
                self.assertTrue(observer)
                self.assertEqual((slot, method, payload), (0, "POST", {"target_slot": 1, "term": 1}))
                self.assertEqual(armed, set())
                if transfer_status == 202:
                    phase.update(owner=1, term=2)
                return 0, transfer_status, None
            if path == "/observe/alarm-events":
                self.assertTrue(observer)
                self.assertEqual(slot, 0)
                if not phase["killed"]:
                    return 0, 200, []
                phase["sink_reads"] += 1
                if phase["sink_reads"] == 1:
                    return 0, 200, []
                phase["now"] = self.DUE + 50
                if wrong_events:
                    return 0, 200, wrong_events(witness)
                phase["witnessed"] = True
                return 0, 200, [witness]
            if path.startswith("/peer-cells/"):
                self.assertFalse(observer)
                name = path.rsplit("/", 1)[-1]
                delta = 5 if name == "one" else 9
                if method == "POST":
                    self.assertEqual(payload, {"id": f"peer-{name}", "delta": delta})
                return 0, 200, {"count": delta, "writes": 1}
            prefix, name, action = path.removeprefix("/").split("/")
            self.assertFalse(observer)
            self.assertEqual(prefix, "alarm-probe")
            if action == "arm":
                self.assertEqual((method, payload), ("POST", {"attempt": self.ATTEMPTS[name], "due_ms": self.DUE}))
                armed.add(name)
            if action == "delete":
                self.assertEqual((name, method, payload), ("two", "POST", {"attempt": self.ATTEMPTS["two"]}))
                cancelled.add(name)
            fired = phase["witnessed"] and name == "one"
            if fired:
                phase["state_reads"] += 1
            complete = fired and phase["state_reads"] > 1
            active = name in armed and name not in cancelled and not complete
            return 0, 200, {"name": name, "scope": self.SCOPE[name], "attempt": self.ATTEMPTS[name] if name in armed else None,
                            "due_ms": self.DUE if name in armed else None,
                            "alarm_at_ms": self.DUE if active or still_armed and name in cancelled else None,
                            "fired": [self.DUE] if fired else [], "completed": self.DUE if complete else None}

        platform.lab.run.side_effect = wall_clock
        platform.control_voter.side_effect = kill
        with (patch.object(probe, "request", request), patch.object(probe.time, "sleep"),
              patch.object(probe.secrets, "token_hex", side_effect=self.ATTEMPTS.values())):
            probe.exercise_alarm(platform, self.PROCESSES, record, probe.ALARM_DEPLOYMENT)
        self.assertEqual(phase["state_reads"], 2)
        return record, requests

    def test_witness_precedes_public_readback_on_the_exact_higher_term_survivor(self):
        for initial_owner in (0, 1):
            with self.subTest(initial_owner=initial_owner):
                record, requests = self.exercise(initial_owner=initial_owner)
                self.assertEqual(record["kill"]["process"], self.PROCESSES[1]["id"])
                self.assertEqual(record["successor"]["slot"], 2)
                self.assertGreater(record["successor"]["term"], record["kill"]["term"])
                self.assertEqual(("transfer" in record), initial_owner == 0)
                self.assertTrue(all(observer for _, _, _, observer, killed, witnessed in requests
                                    if killed and not witnessed))
                alarm = record["alarm"]
                self.assertLess(alarm["kill_confirmed_ms"], alarm["due_ms"])
                self.assertEqual(alarm["final"]["fired"], [self.DUE])
                self.assertEqual(alarm["final"]["completed"], self.DUE)
                self.assertEqual(alarm["final_deleted"]["fired"], [])

    def test_fails_closed_for_an_unavailable_transfer_late_election_or_live_cancelled_alarm(self):
        for options, message in (({"transfer_status": 409}, "off the sink voter"),
                                 ({"late_successor": True}, "before the alarm was due"),
                                 ({"still_armed": True}, "durably delete")):
            with self.subTest(options=options), self.assertRaisesRegex(probe.RunnerError, message):
                self.exercise(**options)

    def test_rejects_a_cancelled_duplicate_wrong_voter_or_changed_occurrence_witness(self):
        for wrong_events in (lambda witness: [{**witness, "name": "two"}],
                             lambda witness: [witness, witness],
                             lambda witness: [{**witness, "slot": 0}],
                             lambda witness: [{**witness, "attempt": "a" * 32}],
                             lambda witness: [{**witness, "scheduled_ms": self.DUE + 1}]):
            with self.assertRaisesRegex(probe.RunnerError, "different, duplicate or cancelled"):
                self.exercise(wrong_events=wrong_events)

    def test_docker_journal_joins_the_original_cohort_and_places_the_kill_before_due(self):
        record, _ = self.exercise(initial_owner=1)

        def event(slot, action, time_ms, attributes):
            return {"Type": "container", "Action": action, "timeNano": time_ms * 1_000_000,
                    "Actor": {"ID": self.PROCESSES[slot]["id"], "Attributes": attributes}}

        events = [event(slot, "start", self.NOW - 1_000, {}) for slot in range(3)]
        events += [event(1, "kill", self.NOW + 1_999, {"signal": "9"}),
                   event(1, "die", self.NOW + 2_000, {"exitCode": "137"})]
        events += [event(slot, "die", self.DUE + 500, {"exitCode": "0"}) for slot in (0, 2)]

        def verify(entries):
            journal = "\n".join(map(json.dumps, entries)).encode()
            cut = probe.verify_journal(journal, record["kill"]["process"])
            probe.verify_alarm_journal(journal, record, cut)

        verify(events)
        self.assertEqual(record["alarm"]["docker_exit_ns"], (self.NOW + 2_000) * 1_000_000)
        wrongly_timed = [*events[:4], event(1, "die", self.DUE, {"exitCode": "137"}), *events[5:]]
        with self.assertRaisesRegex(probe.RunnerError, "before its due time"):
            verify(wrongly_timed)
        restarted = [*events[:5], event(2, "start", self.DUE + 250, {}), *events[5:]]
        with self.assertRaisesRegex(probe.RunnerError, "voter restarted"):
            verify(restarted)

    def test_alarm_cli_defaults_to_exact_profile_and_dispatches_the_physical_driver(self):
        digest = "a" * 64
        revision = "b" * 40
        with TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            report, private = root / "report", root / "private"
            args = ["probe", "--alarm-leader", "--runtime", "Node", "--image", f"sha256:{digest}",
                    "--colima-profile", "lab", "--colima-home", str(root), "--report", str(report),
                    "--private", str(private)]
            manifest = {"tools/multi-raft/primitive_guest_lifecycle_probe.py":
                        probe.hashlib.sha256(Path(probe.__file__).read_bytes()).hexdigest()}
            with (patch("sys.argv", args), patch.object(probe, "source_revision", return_value=(revision, False)),
                  patch.object(probe, "source_manifest", return_value=manifest), patch.object(probe, "Colima") as lab,
                  patch.object(probe, "preflight", return_value={"voter": digest}) as preflight,
                  patch.object(probe, "stage_verified_guest", return_value=({}, {})),
                  patch.object(probe, "allocate_guest_run", return_value="/guest"), patch.object(probe, "Docker") as docker,
                  patch.object(probe, "exercise_alarm", side_effect=probe.RunnerError("stop after dispatch")) as exercise,
                  patch.object(probe, "exercise") as storage):
                platform = docker.return_value
                platform.deploy.return_value = (self.PROCESSES, [], {})
                platform.stop.return_value = {}
                platform.journal_path = private / "journal.jsonl"
                platform.secret_values.return_value = []
                self.assertEqual(probe.main(), 1)
            storage.assert_not_called()
            preflight.assert_called_once_with(lab.return_value, f"sha256:{digest}", revision, manifest,
                                              runtime="Node", feature="javascript",
                                              guest_storage_retry=True)
            configuration = {**probe.ALARM_DEPLOYMENT, "feature": "javascript"}
            self.assertEqual(docker.call_args.args[4:6], ("unmanaged", configuration))
            self.assertEqual(exercise.call_args.args[:2], (platform, self.PROCESSES))
            self.assertEqual(exercise.call_args.args[3], configuration)
            observed = json.loads((report / "guest-alarm-leader-probe.json").read_text())
            self.assertEqual((observed["scope"], observed["case"], observed["configuration"], observed["failure"]),
                             ("diagnostic", "alarm-leader", configuration, "stop after dispatch"))

            for flag, value in (("--occupancy", "1"), ("--namespace", "managed"), ("--image-storage", "extents"),
                                ("--minimum", "s3")):
                with (self.subTest(flag=flag), patch("sys.argv", [*args, flag, value]), patch("sys.stderr"),
                      patch.object(probe, "source_revision") as revision_read, self.assertRaises(SystemExit) as error):
                    probe.main()
                self.assertEqual(error.exception.code, 2)
                revision_read.assert_not_called()
