# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

from itertools import product
import json
import subprocess
import threading
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import MagicMock, call, patch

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

    def test_observes_the_same_exact_membership_in_any_voter_order(self):
        deployment = probe.STANDBY_DEPLOYMENT
        groups = [{"history": namespace + "/" + "a" * 32 + "/" + "b" * 32,
                   "voters": [1, 2, 4], "cells": deployment["occupancy"]} for namespace in ("probe", "sql")]
        view = {"mode": deployment["namespace"], "image": deployment["image"], "minimum": deployment["minimum"]}
        views = [(0, 200, {**view, "slot": slot, "groups": [{**group, "voters": voters} for group in groups]})
                 for slot, voters in ((0, [4, 1, 2]), (3, [2, 4, 1]))]
        with patch.object(probe, "request", side_effect=views):
            self.assertEqual(probe.observe_profiles(None, (0, 3), deployment, expected=groups, members=(1, 2, 4)),
                             groups)

    def test_refuses_a_missing_post_checkpoint_write(self):
        with self.assertRaisesRegex(probe.RunnerError, "lost a checkpoint"):
            self.exercise({**probe.PARKED, "neighbor": None})

    def test_refuses_a_timeout_as_evidence_of_transport_loss(self):
        with self.assertRaisesRegex(probe.RunnerError, "did not lose its response"):
            self.exercise(probe.PARKED, held_exit=28)

    def test_public_request_preserves_curl_exit_through_colima(self):
        for transport, http, expected_http in ((52, "000", None), (28, "000", None), (56, "200", 200)):
            with self.subTest(transport=transport, http=http):
                platform = MagicMock()
                platform.address.return_value = "127.0.0.1:8080"

                def guest(command, *, timeout):
                    fixture = f"curl() {{ printf '\\n%s' {http}; return {transport}; }}\n"
                    result = subprocess.run(["sh", "-s"], input=(fixture + command).encode(),
                                            capture_output=True, timeout=timeout)
                    # Colima returns one for any nonzero guest command.
                    return int(result.returncode != 0), result.stdout, result.stderr

                platform.lab.guest.side_effect = guest
                self.assertEqual(probe.request(platform, 0, "/lifecycle/hold", method="POST"),
                                 (transport, expected_http, None))

    def test_public_request_uses_the_remaining_budget_and_refuses_expiry(self):
        platform = MagicMock()
        platform.address.return_value = "127.0.0.1:8080"
        platform.lab.guest.return_value = (0, b"true\n200\n0", b"")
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
                                                             "voter_slots": 3, "guest_storage_retry": True,
                                                             "sql_child_reply": False})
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


class GuestAdmissionProbeTests(unittest.TestCase):
    def report(self):
        def usage(active, retained):
            return json.dumps({"limit": 3, "active_invocations": active, "retained_bytes": retained})

        return [usage(0, 0), usage(3, 120), "503 application",
                '{"error":"application admission refused","code":"Overloaded","outcome":"unknown"}',
                "143", usage(2, 80), "143", "143", usage(0, 0), "true 200", "514",
                "123 234 345", "joined"]

    def test_requires_live_saturation_a_controlled_disconnect_and_fresh_admission(self):
        transcript = "\n".join(self.report())
        platform = MagicMock()
        platform.address.return_value = "127.0.0.1:8080"
        platform.root = "/tmp/owned-run"
        platform.secrets = {"token": "example"}
        platform.lab.run.return_value = transcript
        with patch.object(probe, "request", return_value=(0, 200, True)) as public:
            record = probe.exercise_guest_admission(platform, "a" * 64, 2)
        public.assert_called_once_with(platform, 2, "/lifecycle/admission-ready")
        script, = platform.lab.run.call_args.args
        subprocess.run(["sh", "-n"], input=script, text=True, check=True)
        self.assertEqual(record["clients"], [123, 234, 345])
        self.assertEqual(record["full"]["active_invocations"], 3)
        self.assertEqual(record["after_first_disconnect"]["active_invocations"], 2)
        self.assertEqual(record["disconnected_client_exit_codes"], [143, 143, 143])
        self.assertEqual(record["drained"]["retained_bytes"], 0)

    def test_rejects_non_application_overload_a_timeout_a_late_drain_and_ambiguous_ownership(self):
        for index, changed, message in (
            (1, '{"limit":3,"active_invocations":2,"retained_bytes":0}', "configured limit"),
            (2, "503 cell", "typed application overload"),
            (4, "28", "controlled disconnect"),
            (5, '{"limit":3,"active_invocations":0,"retained_bytes":0}', "configured limit"),
            (8, '{"limit":3,"active_invocations":0,"retained_bytes":1}', "original reservations"),
            (9, "false 200", "Fresh public ingress"),
            (10, "5000", "after the ingress deadline"),
            (11, "123 123 345", "distinct client transports"),
            (12, "unknown", "did not join"),
        ):
            with self.subTest(index=index), self.assertRaisesRegex(probe.RunnerError, message):
                report = self.report()
                report[index] = changed
                probe.admission_result("\n".join(report), "a" * 64, 0)


class GuestStandbyAdmissionTests(unittest.TestCase):
    PROCESSES = [{"id": f"{slot + 1}" * 64} for slot in range(4)]
    RESERVED = {"node": "1a" * 16, "disk": "2b" * 16}
    GENERATION = "3c" * 16
    CUT = {"process": PROCESSES[3]["id"], "before_start_ms": 200, "witness_ms": 220}

    def exercise(self, *, wrong_boot=False, groups_after_start=None):
        platform = MagicMock()
        platform.voters = [None, None, None, {"identity": self.RESERVED, "used_durable_bytes": 28_672}]
        groups = [{"history": name + "/" + "a" * 32 + "/" + "b" * 32,
                   "voters": [1, 2, 3], "cells": 1} for name in ("probe", "sql")]
        boot = {key: list(bytes.fromhex(value)) for key, value in {
            **self.RESERVED, "process": "ff" * 16 if wrong_boot else self.GENERATION,
        }.items()}
        platform.control_voter.return_value = {"process": self.CUT["process"], "capacity": {
            "boot": boot, "evidence_reference": f"docker:{self.CUT['process']}", "used_durable_bytes": 28_672,
        }}
        view = {"slot": 3, "standby": True, "node": self.RESERVED["node"], "process": self.GENERATION,
                "mode": "managed", "image": "materialized", "minimum": "quorum",
                "groups": groups_after_start if groups_after_start is not None else []}
        state = {"/cells/one": {"count": 5, "writes": 1}, "/peer-cells/one": {"count": 9, "writes": 1}}

        def request(_platform, slot, path, *, method="GET", observer=False, payload=None):
            if observer:
                self.assertEqual((slot, path), (3, "/observe"))
                platform.control_voter.assert_called_once_with("start", 3, self.CUT["process"])
                return 0, 200, view
            if method == "POST":
                platform.control_voter.assert_not_called()
                self.assertEqual(slot, 0)
                self.assertEqual(payload, {"id": "standby-baseline", "delta": state[path]["count"]})
            else:
                platform.control_voter.assert_called_once()
                self.assertEqual(slot, 2)
            return 0, 200, state[path]

        record = {}
        with (
            patch.object(probe, "request", side_effect=request) as requests,
            patch.object(probe, "observe_profiles", return_value=groups) as profiles,
            patch.object(probe, "vm_wall_ms", side_effect=(200, 220)),
        ):
            probe.exercise_standby_admission(platform, self.PROCESSES, record, probe.STANDBY_DEPLOYMENT)
        self.assertEqual(requests.call_count, 5)
        self.assertEqual(profiles.call_args.kwargs, {"expected": groups})
        self.assertEqual(record["guest_state"], state)
        self.assertEqual({key: record["standby_admission"][key] for key in self.CUT}, self.CUT)

    def test_admission_preserves_public_state_and_proves_an_empty_measured_boot(self):
        self.exercise()
        with self.assertRaisesRegex(probe.RunnerError, "does not bind the measured empty guest boot"):
            self.exercise(wrong_boot=True)
        with self.assertRaisesRegex(probe.RunnerError, "is not the reserved empty standby"):
            self.exercise(groups_after_start=[{"voters": [1, 2, 3, 4]}])

    def journal(self):
        def event(slot, action, time_ms):
            attrs = {probe.coverage.SLOT_ROLE_LABEL: "standby" if slot == 3 else "voter"}
            if action == "die":
                attrs["exitCode"] = "0"
            return {"Type": "container", "Action": action, "timeNano": time_ms * 1_000_000,
                    "Actor": {"ID": self.PROCESSES[slot]["id"], "Attributes": attrs}}

        return [event(3, "start", 100), event(3, "die", 120),
                *(event(slot, "start", 150 + slot) for slot in range(3)),
                event(3, "start", 205), *(event(slot, "die", 230 + slot) for slot in range(4))]

    def test_docker_journal_binds_measurement_and_four_joins_to_the_admission_cut(self):
        record = {"voters": self.PROCESSES, "standby_admission": self.CUT}
        events = self.journal()
        probe.verify_standby_journal("\n".join(map(json.dumps, events)).encode(), record)
        with self.assertRaisesRegex(probe.RunnerError, "four joined exits"):
            probe.verify_standby_journal("\n".join(map(json.dumps, events[:-1])).encode(), record)
        early_admission = [*events[:5], {**events[5], "timeNano": 190_000_000}, *events[6:]]
        with self.assertRaisesRegex(probe.RunnerError, "does not bracket"):
            probe.verify_standby_journal("\n".join(map(json.dumps, early_admission)).encode(), record)

    def test_cli_preflights_four_slots_and_stages_the_verified_guest_operator(self):
        digest, revision = "a" * 64, "b" * 40
        with TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            report, private = root / "report", root / "private"
            args = ["probe", "--standby-admission", "--runtime", "V8", "--image", f"sha256:{digest}",
                    "--colima-profile", "lab", "--colima-home", str(root), "--report", str(report),
                    "--private", str(private)]
            manifest = {"tools/multi-raft/primitive_guest_lifecycle_probe.py":
                        probe.hashlib.sha256(Path(probe.__file__).read_bytes()).hexdigest()}
            journal = root / "docker.jsonl"
            journal.write_text("\n".join(map(json.dumps, self.journal())))
            with (
                patch("sys.argv", args), patch.object(probe, "source_revision", return_value=(revision, False)),
                patch.object(probe, "source_manifest", return_value=manifest),
                patch.object(probe, "Colima") as lab,
                patch.object(probe, "preflight", return_value={"voter": digest}) as preflight,
                patch.object(probe, "stage_verified_guest", return_value=({"sha256": digest}, {})),
                patch.object(probe, "allocate_guest_run", return_value="/guest"),
                patch.object(probe, "stage_image") as stage,
                patch.object(probe, "Docker") as docker,
                patch.object(probe, "exercise_standby_admission",
                             side_effect=lambda _, __, record, ___: record.update(standby_admission=self.CUT)),
            ):
                platform = docker.return_value
                platform.deploy.return_value = self.PROCESSES, [], {}
                platform.stop.return_value = {slot: 0 for slot in range(4)}
                platform.journal_path = journal
                self.assertEqual(probe.main(), 0)
            preflight.assert_called_once_with(lab.return_value, f"sha256:{digest}", revision, manifest,
                                              voter_slots=4, runtime="V8", feature="javascript",
                                              guest_storage_retry=True, sql_child_reply=False)
            stage.assert_called_once_with(lab.return_value, f"sha256:{digest}", report, "/guest/report",
                                          {"voter": digest}, feature="javascript", application=digest, runtime="V8",
                                          guest_storage_retry=True)
            self.assertEqual(docker.call_args.args[4], "managed")
            self.assertEqual(platform.deploy.call_args.args[:2], (4, digest))
            record = json.loads((report / "guest-standby-admission-probe.json").read_text())
            self.assertEqual((record["scope"], record["case"], record["status"]),
                             ("diagnostic", "standby-admission", "passed"))
            self.assertEqual(record["voter_exits"], {str(slot): 0 for slot in range(4)})


class ManagedGuestLeaderTests(unittest.TestCase):
    PROCESSES = GuestStandbyAdmissionTests.PROCESSES
    HISTORIES = ("probe/" + "a" * 32 + "/" + "b" * 32, "sql/" + "c" * 32 + "/" + "d" * 32)

    def test_managed_leader_uses_the_five_faults_and_replays_the_original_result(self):
        planned = self.PROCESSES
        groups = [{"history": history, "voters": [1, 2, 3], "cells": 1} for history in self.HISTORIES]
        peer = {"count": 5, "writes": 1}
        platform = MagicMock()
        admitted = {"process": planned[3]["id"], "view": {"node": "a" * 32, "process": "b" * 32}}
        record = {}

        def control(action, slot, process):
            self.assertEqual(process, planned[slot]["id"])
            if action in ("kill", "stop"):
                return {"process": process, "exit_code": 137 if action == "kill" else 0}
            return {"process": process}

        platform.control_voter.side_effect = control

        def select(_platform, slots, history, occupancy, target):
            self.assertEqual(occupancy, 1)
            self.assertIn(target, slots)
            return {"slot": target, "history": history, "committed": 5}

        def kill(_platform, processes, result, before, others, *, probe_path, other_leader):
            self.assertEqual((before["slot"], others, probe_path), (2, (0, 1), "/observe/probe"))
            self.assertEqual(other_leader["slot"], 2)
            result["peer_kill_cut"] = {**other_leader, "applied": 6}
            result["kill"] = platform.control_voter("kill", 2, processes[2]["id"])
            return {**before, "applied": 7}

        def start_standby(_platform, processes, result, _deployment):
            platform.control_voter("start", 3, processes[3]["id"])
            result["standby_admission"] = admitted
            return admitted

        def request(_platform, slot, path, **kwargs):
            if path == "/observe":
                self.assertEqual((slot, kwargs), (3, {"observer": True}))
                return 0, 200, {"slot": 3, "standby": True, "node": "a" * 32, "process": "c" * 32}
            if path == "/peer-cells/one":
                if kwargs:
                    self.assertEqual((slot, kwargs), (3, {"method": "POST", "payload": {"id": "peer", "delta": 5}}))
                return 0, 200, peer
            self.assertEqual(path, "/cells/one")
            return 0, 200, {"count": 0, "writes": 0}

        with (
            patch.object(probe, "enroll_parked_storage", return_value=(peer, [])),
            patch.object(probe, "observe_profiles", return_value=groups) as profiles,
            patch.object(probe, "select_guest_leader", side_effect=select) as transfers,
            patch.object(probe, "kill_parked_owner", side_effect=kill),
            patch.object(probe, "group_owner", return_value={"slot": 0, "committed": 10}) as owners,
            patch.object(probe, "read_parked_storage", return_value=probe.PARKED) as readback,
            patch.object(probe, "observe_minority", return_value={"GET": probe.MINORITY_FAILURE}),
            patch.object(probe, "admit_empty_standby", side_effect=start_standby),
            patch.object(probe, "request", side_effect=request),
            patch.object(probe, "vm_wall_ms", side_effect=(20, 30, 50, 80, 110)),
            patch.object(probe.replacement, "replace", return_value=({"index": 5}, {"index": 11})) as replace,
            patch.object(probe.replacement, "retained_membership", return_value={"index": 12}) as retained,
            patch.object(probe.replacement, "grant_standby_origins") as origins,
        ):
            probe.exercise_managed_leader(platform, planned, record, probe.STANDBY_DEPLOYMENT)

        self.assertEqual(platform.control_voter.call_args_list, [
            call(action, slot, planned[slot]["id"]) for action, slot in (
                ("kill", 2), ("kill", 1), ("start", 2), ("start", 1),
                ("start", 3), ("stop", 3), ("start", 3),
            )
        ])
        self.assertEqual([event["kind"] for event in record["fault_cuts"]], list(probe.coverage.LEADER_FAULT_ORDER))
        self.assertEqual([entry.kwargs["commit_after"] for entry in owners.call_args_list[:2]], [5, 5])
        self.assertEqual([entry.kwargs["applied_through"] for entry in owners.call_args_list], [7, 6, 10, 10])
        self.assertEqual([entry.args[-1] for entry in transfers.call_args_list], [2, 2, 0, 0, 3, 3])
        self.assertEqual([entry.args[1] for entry in replace.call_args_list], list(self.HISTORIES))
        self.assertEqual([entry.args[1] for entry in retained.call_args_list], list(self.HISTORIES))
        self.assertEqual(readback.call_args.args[1], 3)
        self.assertEqual(origins.call_args.args[1], (0, 1))
        self.assertEqual(profiles.call_args.kwargs["members"], (1, 2, 4))
        self.assertEqual(record["retained_boot"], "c" * 32)

    def test_minority_requires_a_live_ingress_and_the_exact_bound_failure(self):
        responses = [(0, 200, True), (0, 503, probe.MINORITY_FAILURE)] * 2
        with patch.object(probe, "request", side_effect=responses) as request:
            probe.observe_minority(object())
        self.assertEqual([item.kwargs.get("method") for item in request.call_args_list], [None, "GET", None, "POST"])
        for wrong in ((0, 200, {"count": 17}), (52, None, None),
                      (0, 503, {"code": "Overloaded", "outcome": "unknown"})):
            with self.subTest(wrong=wrong):
                with patch.object(probe, "request", side_effect=[(0, 200, True), wrong]):
                    with self.assertRaisesRegex(probe.RunnerError, "public minority GET"):
                        probe.observe_minority(object())

    def test_transfer_requires_a_new_term_and_the_prior_committed_prefix(self):
        platform = object()
        history = self.HISTORIES[0]
        before = {"slot": 0, "term": 4, "committed": 9, "membership_revision": 3}
        elected = {"slot": 2, "term": 5, "committed": 10}
        with (
            patch.object(probe, "group_owner", side_effect=(before, elected)) as owner,
            patch.object(probe, "request", return_value=(0, 202, {"term": 4, "member": 3})) as request,
        ):
            self.assertEqual(probe.select_guest_leader(platform, (0, 1, 2), history, 1, 2), elected)
        self.assertEqual(request.call_args.args, (platform, 0, "/transfer/probe"))
        self.assertEqual(request.call_args.kwargs["payload"], {"term": 4, "member": 3, "revision": 3})
        self.assertEqual(owner.call_args.kwargs["previous"], before)
        self.assertEqual(owner.call_args.kwargs["target"], 2)
        self.assertEqual(owner.call_args.kwargs["applied_through"], 9)

    def test_journal_binds_all_five_windows_to_exact_stopped_and_restarted_voters(self):
        def event(slot, action, ms, **attrs):
            role = "standby" if slot == 3 else "voter"
            return {"Type": "container", "Action": action, "timeNano": ms * 1_000_000, "Actor": {
                "ID": self.PROCESSES[slot]["id"],
                "Attributes": {probe.coverage.SLOT_ROLE_LABEL: role, **attrs},
            }}

        events = [
            event(3, "start", 1), event(3, "die", 2, exitCode="0"),
            event(0, "start", 3), event(1, "start", 4), event(2, "start", 5),
            event(2, "kill", 8, signal="9"), event(2, "die", 10, exitCode="137"),
            event(1, "kill", 18, signal="9"), event(1, "die", 20, exitCode="137"),
            event(2, "start", 30), event(1, "start", 35), event(3, "start", 50),
            event(3, "die", 70, exitCode="0"), event(3, "start", 80),
            *(event(slot, "die", 100 + slot, exitCode="0") for slot in range(4)),
        ]
        record = {
            "voters": self.PROCESSES, "kill": {"process": self.PROCESSES[2]["id"]},
            "standby_admission": {"process": self.PROCESSES[3]["id"], "before_start_ms": 45, "witness_ms": 55},
            "fault_cuts": [{"kind": kind, "witness_ms": stamp,
                            "subjects": [self.PROCESSES[slot]["id"] for slot in slots]}
                           for kind, stamp, slots in zip(probe.coverage.LEADER_FAULT_ORDER,
                                                        (12, 25, 40, 60, 90),
                                                        ((2,), (1,), (1,), (2, 3), (3,)))],
        }

        def check(journal):
            probe.verify_managed_leader_journal("\n".join(map(json.dumps, journal)).encode(), record)

        check(events)
        with self.assertRaisesRegex(probe.RunnerError, "SIGKILL"):
            check(events[:7] + events[8:])
        with self.assertRaisesRegex(probe.RunnerError, "four joined exits"):
            check(events[:13] + events[14:])
        record["fault_cuts"][1]["witness_ms"] = 34
        with self.assertRaisesRegex(probe.RunnerError, "outside their Docker lifecycle cuts"):
            check(events)


class GuestNamedShutdownTests(unittest.TestCase):
    PROCESSES = [{"id": f"{slot + 1}" * 64} for slot in range(3)]
    IDENTITY = {"client": "52434231" + "a" * 24, "sequence": 1,
                "source_incarnation": "b" * 32, "target_incarnation": "c" * 32,
                "request_sha256": probe.NAMED_SHUTDOWN_DIGEST}

    def exercise(self, *, wrong_identity=None, owner_change=False):
        started, stopped, restarted = (threading.Event() for _ in range(3))
        target = {"slot": 2, "term": 2}
        source = {"slot": 1, "term": 4}
        successor = {"slot": 0, "term": 3}
        platform = MagicMock()
        deployment = probe.NAMED_SHUTDOWN_DEPLOYMENT
        groups = [{"history": name + "/" + "a" * 32 + "/" + "b" * 32, "voters": [1, 2, 3], "cells": 1}
                  for name in ("probe", "sql")]
        journal = []

        def control(action, slot, process):
            self.assertEqual((slot, process), (2, self.PROCESSES[2]["id"]))
            if action == "stop":
                self.assertTrue(started.is_set())
                stopped.set()
                journal.append("stop")
                return {"process": process, "exit_code": 0}
            self.assertEqual(action, "start")
            self.assertTrue(stopped.is_set())
            restarted.set()
            journal.append("start")
            return {"process": process}

        def request(_, slot, path, *, method="GET", observer=False, deadline=None):
            if path == "/named-shutdown/hold":
                self.assertEqual((slot, method), (2, "POST"))
                started.set()
                self.assertTrue(stopped.wait(2))
                return 52, None, None
            if path == "/lifecycle/ready":
                self.assertEqual(slot, 2)
                self.assertIsNotNone(deadline)
                return 0, 200, started.wait(1)
            if path == "/observe/sql-fault/topology":
                self.assertFalse(stopped.is_set())
                observed = {"term": target["term"] + int(owner_change)}
                if owner_change:
                    stopped.set()  # Unblock the test's request worker when the driver refuses the cut.
                return 0, 200, {"slot": slot, "sql": observed}
            if path == "/observe/named-retry/before-write":
                return 0, 200, {"source_absent": True, "target_incarnation": self.IDENTITY["target_incarnation"]}
            if path == "/observe/named-retry/shutdown-identity":
                self.assertFalse(stopped.is_set())
                return 0, 200, self.IDENTITY.copy()
            if path == "/observe/named-retry/shutdown-interrupted":
                self.assertTrue(restarted.is_set())
                self.assertTrue(observer)
                self.assertEqual(slot, 2)
                journal.append("receipt")
                return 0, 200, {**self.IDENTITY, "code": "Interrupted", "checkpoints": 1, **(wrong_identity or {})}
            if path == "/observe/named-retry/shutdown-changed-input":
                self.assertTrue(restarted.is_set())
                return 0, 200, {"code": "CommandConflict"}
            if path == "/cells/one":
                return 0, 200, {"count": 0, "writes": 0}
            if path == "/named-shutdown/state":
                if slot == 0:
                    return 0, 200, probe.EMPTY
                self.assertTrue(restarted.is_set())
                early = {**probe.EMPTY, "checkpoint": "held"}
                return 0, 200, early if slot == 2 else probe.PARKED
            if path == "/named-shutdown/neighbor":
                self.assertTrue(restarted.is_set())
                journal.append("neighbor")
                return 0, 200, "held"
            raise AssertionError(path)

        platform.control_voter.side_effect = control
        record = {}
        with (patch.object(probe, "request", request),
              patch.object(probe, "exercise_guest_admission", return_value={"limit": 3}) as admission,
              patch.object(probe, "observe_profiles", return_value=groups) as profiles,
              patch.object(probe, "named_owners",
                           side_effect=[{"probe": source, "sql": target}, {"probe": source, "sql": successor}])
              as owners):
            probe.exercise_named_shutdown(platform, self.PROCESSES, record, deployment)
        self.assertEqual(owners.call_args.args, (platform, (0, 1)))
        self.assertEqual(owners.call_args.kwargs, {"after_term": 2})
        self.assertEqual(profiles.call_args.kwargs, {"expected": groups})
        admission.assert_called_once_with(platform, self.PROCESSES[0]["id"], 0)
        self.assertEqual(record["ingress_admission"], {"limit": 3})
        self.assertEqual(journal, ["stop", "start", "receipt", "neighbor"])
        return record

    def test_retains_original_interruption_and_reopens_the_target_writer(self):
        record = self.exercise()
        self.assertEqual(record["original_child"], self.IDENTITY)
        self.assertEqual(record["interruption"], {**self.IDENTITY, "code": "Interrupted", "checkpoints": 1})
        self.assertEqual(record["state"], probe.PARKED)

    def test_rejects_a_changed_receipt_identity_and_untyped_checkpoint_count(self):
        for different in ({"source_incarnation": "d" * 32}, {"checkpoints": True}, {"code": "Ambiguous"}):
            with self.subTest(different=different), self.assertRaisesRegex(probe.RunnerError, "exact retained"):
                self.exercise(wrong_identity=different)

    def test_does_not_stop_a_replaced_owner(self):
        with self.assertRaisesRegex(probe.RunnerError, "original target changed"):
            self.exercise(owner_change=True)

    def test_journal_requires_clean_stop_restart_and_final_join_for_original_container(self):
        record = {"voters": self.PROCESSES, "joined_stop": {"process": self.PROCESSES[2]["id"]}}

        def row(slot, action, tick, attrs=None):
            return {"Type": "container", "Action": action, "timeNano": tick,
                    "Actor": {"ID": self.PROCESSES[slot]["id"], "Attributes": attrs or {}}}

        def verify(rows):
            probe.verify_named_shutdown_journal("\n".join(map(json.dumps, rows)).encode(), record)

        clean = {"exitCode": "0"}
        entries = [row(0, "start", 1), row(1, "start", 2), row(2, "start", 3), row(2, "die", 4, clean),
                   row(2, "start", 5), row(0, "die", 6, clean), row(1, "die", 7, clean), row(2, "die", 8, clean)]
        verify(entries)
        with self.assertRaisesRegex(probe.RunnerError, "exact joined stop"):
            verify(entries[:3] + [row(2, "die", 4, {"exitCode": "137"})] + entries[4:])
        with self.assertRaisesRegex(probe.RunnerError, "exact joined stop"):
            verify(entries[:4] + [row(1, "start", 5)] + entries[5:])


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
                                              voter_slots=3, runtime="Node", feature="javascript",
                                              guest_storage_retry=True, sql_child_reply=False)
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
