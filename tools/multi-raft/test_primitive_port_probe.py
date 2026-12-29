# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Port fault proof and SDK choreography without Docker or RustFS."""

from concurrent.futures import Future
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import Mock, patch

import primitive_port_probe as probe
from primitive_lab import RunnerError


def observation(slot, term, leader, committed):
    return {
        "namespace": "probe", "group": "05" * 16, "incarnation": "04" * 16,
        "membership_revision": 1, "member": slot + 1, "term": term,
        "leader": leader + 1, "committed": committed, "applied": committed, "ready": True,
    }


def event(action, process, **attributes):
    return json.dumps({"Type": "container", "Action": action,
                       "Actor": {"ID": process, "Attributes": attributes}})


class PortImageTests(unittest.TestCase):
    def test_stages_only_the_preflighted_voter_and_checks_the_guest_copy(self):
        artifact = b"voter executable"
        digest = hashlib.sha256(artifact).hexdigest()
        revision = "a" * 40
        image = "sha256:" + "b" * 64
        source = "tools/multi-raft/primitive_port_probe.py"
        manifest = {source: "c" * 64}
        lab = Mock()
        lab.docker.side_effect = [
            f"linux 2 6 {16 << 30}", "", revision, f"{manifest[source]}  {source}",
            f"{digest}  /usr/local/bin/cellule-primitive-coverage",
        ]
        digests = probe.preflight(lab, image, revision, manifest, voter_only=True)
        self.assertEqual(digests, {"voter": digest})
        self.assertEqual(lab.docker.call_args.args[-1], "/usr/local/bin/cellule-primitive-coverage")

        def copy_voter(*args):
            if args[0] == "cp":
                self.assertEqual(args[1], "staged:/usr/local/bin/cellule-primitive-coverage")
                Path(args[2]).write_bytes(artifact)
            return "staged"

        lab.docker.side_effect = copy_voter
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory)
            lab.run.side_effect = ["", f"{digest}  voter"]
            probe.stage_image(lab, image, report, "/guest/report", digests, voter_only=True)
            self.assertEqual([path.name for path in (report / "binaries/native").iterdir()], ["voter"])
            self.assertEqual(lab.run.call_args.args[0], "cd /guest/report/binaries/native && sha256sum voter")
            lab.run.side_effect = ["", f"{'d' * 64}  voter"]
            with self.assertRaisesRegex(RunnerError, "guest mirror's executables differ"):
                probe.stage_image(lab, image, report, "/guest/report", digests, voter_only=True)


class PortProfileTests(unittest.TestCase):
    def test_each_voter_must_observe_the_selected_profile(self):
        lab = probe.PortLab.__new__(probe.PortLab)
        lab.mode = "unmanaged"
        lab.deployment = {**probe.DEPLOYMENT, "image": "extents", "minimum": "s3"}
        lab.voters = [
            {"slot": slot, "identity": {"node": f"node-{slot}", "process": f"process-{slot}"}}
            for slot in range(3)
        ]
        profiles = [
            {"slot": voter["slot"], **voter["identity"], "standby": False,
             "deployment": {"mode": "unmanaged", "target": "sql", "image": "extents", "minimum": "s3"}}
            for voter in lab.voters
        ]
        lab.request = Mock(side_effect=[(200, profile) for profile in profiles])
        self.assertEqual(lab.observe_profile(), [
            {key: profile[key] for key in ("slot", "node", "process", "deployment")} for profile in profiles
        ])
        for changed in (
                {**profiles[1], "deployment": {**profiles[1]["deployment"], "image": "materialized"}},
                {**profiles[1], "deployment": {**profiles[1]["deployment"], "minimum": "quorum"}},
                {**profiles[1], "process": profiles[0]["process"]}):
            lab.request.side_effect = [(200, profiles[0]), (200, changed)]
            with self.assertRaisesRegex(RunnerError, "Voter 1 did not observe"):
                lab.observe_profile()

    def test_supervised_diagnostic_requires_each_voter_to_report_supervision(self):
        lab = probe.PortLab.__new__(probe.PortLab)
        lab.mode = "unmanaged"
        lab.deployment = {**probe.DEPLOYMENT, "container_port_supervision": True}
        lab.voters = [{"slot": 0, "identity": {"node": "node", "process": "process"}}]
        profile = {"slot": 0, "node": "node", "process": "process", "standby": False,
                   "deployment": {"mode": "unmanaged", "target": "sql", "image": "materialized",
                                  "minimum": "quorum", "container_port_supervision": True,
                                  "container_port_maintenance_held": True}}
        lab.request = Mock(return_value=(200, profile))
        self.assertEqual(lab.observe_profile()[0]["deployment"], profile["deployment"])
        profile["deployment"]["container_port_maintenance_held"] = False
        with self.assertRaisesRegex(RunnerError, "Voter 0 did not observe"):
            lab.observe_profile()

    def test_public_command_requires_the_selected_receipt_minimum(self):
        lab = probe.PortLab.__new__(probe.PortLab)
        lab.client, lab.command_sequence = "fixture", 0
        lab.deployment = {**probe.DEPLOYMENT, "minimum": "s3"}
        body = {"durability": "s3", "sequence": 1, "result": {"ok": {"hits": 1}}}
        lab.command = Mock(side_effect=[(200, body), (200, {**body, "durability": "quorum"})])
        self.assertEqual(lab.action(0, "fetch"), {"sequence": 1, "hits": 1})
        with self.assertRaisesRegex(RunnerError, "did not return a receipt at minimum s3"):
            lab.action(0, "fetch")


class PortOracleTests(unittest.TestCase):
    def test_successor_agreement_rejects_stale_follower_and_changed_history(self):
        before = observation(1, 3, 1, 5)
        survivors = {
            0: observation(0, 4, 2, 6),
            2: observation(2, 4, 2, 6),
        }
        self.assertEqual(probe.agreed_leader(survivors, previous=before), 2)
        survivors[0]["term"] = 3
        self.assertIsNone(probe.agreed_leader(survivors, previous=before))
        survivors[0]["term"] = 4
        survivors[2]["incarnation"] = "80" * 16
        self.assertIsNone(probe.agreed_leader(survivors, previous=before))

    def test_listener_requires_matching_command_and_physical_start(self):
        output = "PID COMMAND\n12 /bin/sleep 60\n32 " + " ".join(probe.LISTENER)
        self.assertEqual(probe.listener_pid(output), 32)
        stat = "32 (fixture listener) S " + " ".join(["0"] * 18) + " 1234 0"
        self.assertEqual(probe.listener_start(stat, 32), 1234)
        with self.assertRaises(RunnerError):
            probe.listener_pid(output + "\n33 " + " ".join(probe.LISTENER))
        with self.assertRaises(RunnerError):
            probe.listener_start(stat, 33)

    def test_receipts_reject_changed_generation_listener_and_duplicate_fetch(self):
        before = {"generation": 2, "resource": "d" * 64, "hits": 1, "sequence": 17}
        after = {**before, "hits": 2, "sequence": 20}
        listener = {"resource": before["resource"], "pid": 51, "start_ticks": 300}
        probe.verify_fetches(before, after, listener, listener)
        for candidate in ({**after, "generation": 3}, {**after, "hits": 3}, {**after, "sequence": 17}):
            with self.assertRaises(RunnerError):
                probe.verify_fetches(before, candidate, listener, listener)
        with self.assertRaises(RunnerError):
            probe.verify_fetches(before, after, listener, {**listener, "start_ticks": 301})

    def test_journal_requires_the_exact_sigkill_and_refuses_restart(self):
        process = "e" * 64
        start = event("start", process)
        kill = event("kill", process, signal="9")
        die = event("die", process, exitCode="137")
        probe.verify_journal("\n".join((start, kill, die)).encode(), process)
        for events in (
            (start, event("kill", "f" * 64, signal="9"), die),
            (start, kill, event("die", process, exitCode="0")),
            (start, kill, die, start),
            (start, kill, die, kill, die),
        ):
            with self.assertRaises(RunnerError):
                probe.verify_journal("\n".join(events).encode(), process)


class FakeLab:
    def __init__(self, hits=1):
        self.calls = []
        self.killed = False
        self.first_fetch_hits = hits
        self.containers = {"port-controller": "controller"}
        self.processes = [{"id": f"slot-{slot}"} for slot in range(3)]

    def request(self, slot, path, timeout, **kwargs):
        self.calls.append(("http", slot, path))
        if path == "/enroll/p0":
            return 200, {"enrolled": "p0"}
        term, leader, index = (4, 2, 35) if self.killed else (3, 1, 30)
        return 200, observation(slot, term, leader, index)

    def action(self, slot, operation):
        self.calls.append((operation, slot))
        if operation == "start":
            return {"started": True}
        if operation == "destroy":
            return {"destroyed": True}
        if operation == "fetch":
            return {"generation": 1, "resource": "a" * 64,
                    "hits": 2 if self.killed else self.first_fetch_hits,
                    "sequence": 24 if self.killed else 21}
        raise AssertionError(operation)

    def process_state(self, process):
        if self.killed and process == "slot-1":
            return {"running": False, "exit_code": 137, "pid": 0}
        pid = {"controller": 30, "slot-0": 31, "slot-1": 32, "slot-2": 33}[process]
        return {"running": True, "exit_code": 0, "pid": pid}

    def control_voter(self, action, slot, process):
        self.calls.append((action, slot))
        if action != "kill" or slot != 1 or process != "slot-1" or self.killed:
            raise AssertionError((action, slot, process))
        self.killed = True
        return {"process": process, "exit_code": 137}

    def resource_state(self, resource, timeout):
        self.calls.append(("resource-state", resource, timeout))
        return {"resource": resource, "image": "sha256:" + "c" * 64, "running": False, "pid": 0}

    def listener(self, resource):
        return {"pid": 51, "start_ticks": 300, "resource": resource}

    def clean_provider(self):
        self.calls.append(("verified-provider-cleanup",))


class ProbeChoreographyTests(unittest.TestCase):
    def test_one_fetch_per_term_and_the_actual_leader_is_killed(self):
        lab, record = FakeLab(), {}
        probe.exercise(lab, lab.processes, record)
        actions = [call for call in lab.calls if call[0] != "http"]
        self.assertEqual(actions, [("start", 1), ("fetch", 1), ("kill", 1), ("fetch", 2),
                                   ("destroy", 2), ("verified-provider-cleanup",)])
        self.assertEqual(record["kill"], {"slot": 1, "term": 3, "pid": 32,
                                         "process": "slot-1", "exit_code": 137})
        self.assertEqual(set(record["after"]["voters"]), {0, 2})
        self.assertEqual(record["after"]["listener"], record["before"]["listener"])

    def test_bad_initial_count_does_not_kill_a_voter(self):
        lab, record = FakeLab(hits=2), {}
        with self.assertRaises(RunnerError):
            probe.exercise(lab, lab.processes, record)
        self.assertFalse(lab.killed)

    def test_successor_with_a_different_listener_is_refused(self):
        lab, record = FakeLab(), {}
        with patch.object(lab, "listener", side_effect=[
            {"pid": 51, "start_ticks": 300, "resource": "a" * 64},
            {"pid": 51, "start_ticks": 310, "resource": "a" * 64},
        ]), self.assertRaises(RunnerError):
            probe.exercise(lab, lab.processes, record)
        self.assertTrue(lab.killed)
        self.assertNotIn("destroyed", record)


class FakeDestroyRecoveryLab(FakeLab):
    resource = "a" * 64

    def __init__(self):
        super().__init__()
        self.term, self.leader, self.committed = 3, 1, 30
        self.resources = [[self.resource], [self.resource], []]
        self.staged = {"generation": 1, "resource": self.resource, "sequence": 23, "revision": 3,
                       "intent": "deleted", "observation": "pending"}
        self.event_times = {"die": 100, "destroy": 200}
        self.replace_listener = False
        self.listener_reads = 0
        self.change_term_before_cut = False
        self.change_term_after_cleanup = False

    def request(self, slot, path, timeout, *, body=None, **kwargs):
        self.calls.append(("http", slot, path))
        if path == "/enroll/p0":
            return 200, {"enrolled": "p0"}
        if path == "/transfer/probe":
            if slot != self.leader or body != {"member": 1, "term": 3, "revision": 1}:
                raise AssertionError((slot, body))
            self.term, self.leader, self.committed = 4, 0, 32
            return 202, {"member": 1, "term": 3}
        return 200, observation(slot, self.term, self.leader, self.committed)

    def action(self, slot, operation):
        if slot != 0 or self.killed:
            raise AssertionError((operation, slot))
        if operation == "stage-delete":
            self.calls.append((operation, slot))
            self.committed += 4
            if self.change_term_before_cut:
                self.term += 1
            return self.staged
        return super().action(slot, operation)

    def process_state(self, process):
        if self.killed:
            if process == "slot-0":
                return {"running": False, "exit_code": 137, "pid": 0}
            if process == "slot-1":
                return {"running": True, "exit_code": 0, "pid": 32}
        return super().process_state(process)

    def control_voter(self, action, slot, process):
        self.calls.append((action, slot))
        if action != "kill" or slot != 0 or process != "slot-0" or self.killed:
            raise AssertionError((action, slot, process))
        self.killed = True
        self.term, self.leader, self.committed = 5, 2, 40
        return {"process": process, "exit_code": 137}

    def owned_resources(self, timeout):
        self.calls.append(("engine-observe", self.killed))
        state = self.resources.pop(0)
        if not state and self.killed and self.change_term_after_cleanup:
            self.term += 1
        return state

    def listener(self, resource):
        self.listener_reads += 1
        original = super().listener(resource)
        if self.replace_listener and self.listener_reads > 1:
            original["start_ticks"] += 1
        return original

    def engine_time(self):
        return "after" if self.killed else "before"

    def engine_event(self, identifier, action, since, until):
        expected = {"die": "slot-0", "destroy": self.resource}
        if not self.killed or (identifier, since, until) != (expected[action], "before", "after"):
            raise AssertionError((identifier, action, since, until))
        return {"Actor": {"Attributes": {"exitCode": "137"}}, "timeNano": self.event_times[action]}


class DestroyRecoveryTests(unittest.TestCase):
    def test_transfers_proves_pending_and_kills_only_the_held_voter(self):
        lab, record = FakeDestroyRecoveryLab(), {}
        probe.exercise_destroy_recovery(lab, lab.processes, record)
        ordered = [call for call in lab.calls if call[0] != "http"]
        self.assertEqual(ordered, [("start", 0), ("fetch", 0), ("engine-observe", False),
                                   ("stage-delete", 0), ("engine-observe", False), ("kill", 0),
                                   ("engine-observe", True)])
        self.assertEqual(record["pending_delete"]["revision"], 3)
        self.assertEqual(record["kill"], {"slot": 0, "term": 4, "pid": 31,
                                         "process": "slot-0", "exit_code": 137})
        self.assertEqual(record["after_kill"]["leader"], 2)
        self.assertEqual(set(record["after_kill"]["voters"]), {1, 2})
        cleanup = record["autonomous_cleanup"]
        self.assertEqual((cleanup["resource"], cleanup["generation"]), (lab.resource, 1))
        self.assertEqual((cleanup["voter_die_ns"], cleanup["resource_destroy_ns"]), (100, 200))

    def test_timeout_retains_original_engine_state_without_proving_cleanup(self):
        lab, record = FakeDestroyRecoveryLab(), {}
        lab.resources[-1] = [lab.resource]
        clock = [0]
        owned_resources = lab.owned_resources

        def list_resources(timeout):
            owned = owned_resources(timeout)
            if lab.killed:
                clock[0] = probe.OBSERVE_SECONDS
            return owned

        with patch.object(probe.time, "monotonic", side_effect=lambda: clock[0]), \
                patch.object(probe.time, "sleep"), patch.object(lab, "owned_resources", side_effect=list_resources), \
                self.assertRaisesRegex(RunnerError, "Autonomous provider recovery did not remove"):
            probe.exercise_destroy_recovery(lab, lab.processes, record)

        self.assertEqual(record["failure_observation"], {
            "resource": lab.resource, "original_last_listed": True,
            "original_last_listed_at_ms": 90_000, "last_engine_read": "observed",
            "engine_after_failure": {
                "resource": lab.resource, "image": "sha256:" + "c" * 64, "running": False, "pid": 0,
            },
        })
        self.assertNotIn("autonomous_cleanup", record)
        self.assertEqual(lab.calls[-1], ("resource-state", lab.resource, 5))

    def test_engine_listing_timeout_can_recover_before_the_destroy_deadline(self):
        lab, record, clock = FakeDestroyRecoveryLab(), {}, [0]
        owned_resources = lab.owned_resources
        timeouts = []

        def list_resources(timeout):
            if lab.killed and not timeouts:
                timeouts.append(timeout)
                clock[0] = timeout
                raise subprocess.TimeoutExpired("docker ps", timeout)
            return owned_resources(timeout)

        with patch.object(probe.time, "monotonic", side_effect=lambda: clock[0]), \
                patch.object(probe.time, "sleep"), patch.object(lab, "owned_resources", side_effect=list_resources):
            probe.exercise_destroy_recovery(lab, lab.processes, record)

        self.assertEqual(timeouts, [5])
        self.assertEqual(record["autonomous_cleanup"]["resource_destroy_ns"], 200)
        self.assertNotIn("failure_observation", record)

    def test_engine_listing_timeout_at_deadline_preserves_last_known_state(self):
        lab, record, clock = FakeDestroyRecoveryLab(), {}, [0]
        lab.resources.insert(-1, [lab.resource])
        owned_resources = lab.owned_resources

        def list_resources(timeout):
            if lab.killed:
                if clock[0] > 0:
                    clock[0] = probe.OBSERVE_SECONDS
                    raise subprocess.TimeoutExpired("docker ps", timeout)
                clock[0] = 1
            return owned_resources(timeout)

        with patch.object(probe.time, "monotonic", side_effect=lambda: clock[0]), \
                patch.object(probe.time, "sleep"), patch.object(lab, "owned_resources", side_effect=list_resources), \
                self.assertRaisesRegex(RunnerError, "Autonomous provider recovery did not remove"):
            probe.exercise_destroy_recovery(lab, lab.processes, record)

        evidence = record["failure_observation"]
        self.assertEqual(evidence["last_engine_read"], "timeout")
        self.assertIs(evidence["original_last_listed"], True)
        self.assertEqual(evidence["original_last_listed_at_ms"], 1_000)
        self.assertNotIn("autonomous_cleanup", record)

    def test_later_process_timeout_preserves_observed_engine_removal(self):
        lab, record = FakeDestroyRecoveryLab(), {}
        read_process_state = lab.process_state

        def process_state(process):
            if lab.killed and not lab.resources:
                raise subprocess.TimeoutExpired("docker inspect", 15)
            return read_process_state(process)

        with patch.object(lab, "process_state", side_effect=process_state), \
                self.assertRaises(subprocess.TimeoutExpired):
            probe.exercise_destroy_recovery(lab, lab.processes, record)

        self.assertIs(record["failure_observation"]["original_last_listed"], False)
        self.assertEqual(record["failure_observation"]["last_engine_read"], "observed")
        self.assertNotIn("autonomous_cleanup", record)

    def test_unavailable_failure_observation_does_not_persist_engine_error(self):
        lab, record = FakeDestroyRecoveryLab(), {}
        with patch.object(lab, "resource_state", side_effect=RunnerError("private engine output")):
            probe.record_failure_observation(lab, record, lab.resource, {"original_last_listed": True})
        self.assertEqual(record["failure_observation"], {
            "resource": lab.resource, "original_last_listed": True, "engine_after_failure": None,
        })

    def test_refuses_pending_receipt_for_another_binding_or_wrong_outcome(self):
        for key, value in (("intent", "running"), ("observation", "confirmed"),
                           ("generation", 2), ("resource", "b" * 64), ("sequence", 21)):
            with self.subTest(key=key):
                lab = FakeDestroyRecoveryLab()
                lab.staged[key] = value
                with self.assertRaisesRegex(RunnerError, "did not prove pending retirement"):
                    probe.exercise_destroy_recovery(lab, lab.processes, {})
                self.assertFalse(lab.killed)

    def test_refuses_changed_epoch_or_resource_before_the_kill(self):
        for setup, error in (
                ({"change_term_before_cut": True}, "did not retain the term"),
                ({"resources": [[FakeDestroyRecoveryLab.resource], []]}, "was not live"),
                ({"replace_listener": True}, "was not live")):
            with self.subTest(setup=setup):
                lab = FakeDestroyRecoveryLab()
                for name, value in setup.items():
                    setattr(lab, name, value)
                with self.assertRaisesRegex(RunnerError, error):
                    probe.exercise_destroy_recovery(lab, lab.processes, {})
                self.assertFalse(lab.killed)

    def test_refuses_a_replacement_or_out_of_order_provider_deletion(self):
        for setup, error in (
                ({"resources": [[FakeDestroyRecoveryLab.resource], [FakeDestroyRecoveryLab.resource],
                                ["b" * 64]]}, "changed the original Engine resource"),
                ({"event_times": {"die": 200, "destroy": 100}}, "after the observed voter died"),
                ({"change_term_after_cleanup": True}, "successor term or survivor roster changed")):
            with self.subTest(setup=setup):
                lab, record = FakeDestroyRecoveryLab(), {}
                for name, value in setup.items():
                    setattr(lab, name, value)
                with self.assertRaisesRegex(RunnerError, error):
                    probe.exercise_destroy_recovery(lab, lab.processes, record)
                self.assertTrue(lab.killed)
                self.assertNotIn("autonomous_cleanup", record)


class SdkRequestTests(unittest.TestCase):
    def test_sdk_requests_send_private_bearer_and_json_string_body(self):
        requests = []

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                requests.append((self.path, self.headers.get("Authorization"),
                                 self.headers.get("x-command-id"), body))
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b'{"enrolled":"p0"}')

            def log_message(self, *args):
                return

        class Shell:
            def run(self, script, timeout):
                result = subprocess.run(["sh", "-s"], input=script, text=True,
                                        capture_output=True, timeout=timeout, check=True)
                return result.stdout

        with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
            thread = threading.Thread(target=server.serve_forever)
            thread.start()
            try:
                lab = probe.PortLab.__new__(probe.PortLab)
                lab.lab = Shell()
                lab.address = lambda *_: f"127.0.0.1:{server.server_port}"
                lab.secrets = {"token": "fixture"}
                status, reply = lab.request(0, "/enroll/p0", 5, headers={"x-creation-id": "creation"})
                self.assertEqual((status, reply), (200, {"enrolled": "p0"}))
                lab.request(0, "/sdk/p0/container-port", 5, body="fetch", headers={"x-command-id": "one"})
            finally:
                server.shutdown()
                thread.join()
        self.assertEqual(requests, [
            ("/enroll/p0", "Bearer fixture", None, b""),
            ("/sdk/p0/container-port", "Bearer fixture", "one", b'"fetch"'),
        ])


class ManifestStagingTests(unittest.TestCase):
    def test_private_voter_manifests_are_staged_inside_the_guest(self):
        class FakeGuest:
            def __init__(self):
                self.docker_calls, self.shell, self.files = [], [], {}

            def docker(self, *args, **kwargs):
                self.docker_calls.append(args)
                return "c" * 64

            def run(self, script, **kwargs):
                self.shell.append(script)
                if script.startswith("stat"):
                    return "999"
                if script.startswith("cat"):
                    return '{"format": 1}'
                return ""

            def guest(self, script, **kwargs):
                self.shell.append(script)
                return 0, b"", b""

            def push(self, directory, files):
                self.files[directory] = files

        lab = probe.PortLab.__new__(probe.PortLab)
        lab.lab = FakeGuest()
        lab.root, lab.prefix, lab.user = "/guest/run", "10.231.4", "1000:1000"
        lab.network_name, lab.ident, lab.labels = "owned-network", "port-owner-run", []
        lab.controller_image, lab.scaffold_image = "controller-image", "scaffold-image"
        lab.helper_image = "sha256:" + "d" * 64
        lab.allow_reopen = False
        lab.deployment = {**probe.DEPLOYMENT, "container_port_supervision": True}
        lab.provider_owner, lab.containers = "owner", {}
        lab.voters = [{"slot": slot, "disk": f"/guest/slot-{slot}"} for slot in range(3)]

        with patch.object(probe.Docker, "configure") as configure:
            lab.configure(3, {"bucket": "rustfs"})
            configure.assert_called_once_with(3, {"bucket": "rustfs"})
        create, start = lab.lab.docker_calls
        self.assertEqual(create[0], "create")
        self.assertIn("type=bind,src=/var/run/docker.sock,dst=/var/run/docker.sock", create)
        self.assertIn("name=owned-network,ip=10.231.4.3", create)
        self.assertEqual(start, ("start", "c" * 64))
        config, mode = lab.lab.files["/guest/run/port-controller"]["controller.json"]
        self.assertEqual(json.loads(config)["helper_image"], lab.helper_image)
        self.assertNotIn("allow_reopen", json.loads(config))
        self.assertEqual(mode, 0o600)
        for slot in range(3):
            disk = f"/guest/slot-{slot}"
            self.assertIn(f"install -m 600 -- /guest/run/port-controller/state/clients/slot-{slot}.json "
                          f"{disk}/container-controller.json", lab.lab.shell)
            data, mode = lab.lab.files[disk]["config.json"]
            self.assertEqual(json.loads(data)["container_controller"], f"{disk}/container-controller.json")
            self.assertIs(json.loads(data)["container_port_supervision"], True)
            self.assertEqual(mode, 0o600)
            self.assertEqual(set(lab.lab.files[disk]), {"config.json"})


class FakeLeasedLab(FakeLab):
    def __init__(self):
        super().__init__()
        self.leader, self.term = 0, 3
        self.first_dead, self.owner_dead, self.restarted = False, False, False
        self.frames = []
        self.close_code = 1006

    def request(self, slot, path, timeout, **kwargs):
        if path == probe.SOCKET_STATE:
            return 200, {
                "id": 77, "opened": True, "frames": list(self.frames),
                "closes": [{"code": self.close_code, "reason": "", "was_clean": False}]
                if self.owner_dead else [],
            }
        if path == "/transfer/probe":
            requested = kwargs["body"]
            assert slot == self.leader and requested["term"] == self.term
            self.leader = requested["member"] - 1
            self.term += 1
            self.calls.append(("transfer", self.leader))
            return 202, {"term": requested["term"], "member": requested["member"]}
        if path == "/enroll/p0":
            return 200, {"enrolled": "p0"}
        return 200, observation(slot, self.term, self.leader, 30 + self.term)

    def action(self, slot, operation):
        assert slot == self.leader, (slot, self.leader)
        self.calls.append((operation, slot))
        if operation == "start":
            return {"started": True}
        if operation == "decline":
            return {"status": 302}
        if operation == "upgrade":
            self.frames.append("0")
            return {"id": 77}
        if operation == "socket-endpoint":
            return {"generation": 1, "hits": 1, "resource": "a" * 64}
        if operation == "destroy":
            return {"destroyed": True}
        self.frames.append(operation["send"])
        return {"id": 77}

    def process_state(self, process):
        if ((process == "slot-1" and self.first_dead and not self.restarted)
                or (process == "slot-0" and self.owner_dead)):
            return {"running": False, "exit_code": 137, "pid": 0}
        if process == "slot-1" and self.restarted:
            return {"running": True, "exit_code": 0, "pid": 55}
        return super().process_state(process)

    def control_voter(self, action, slot, process):
        self.calls.append((action, slot))
        if action == "start":
            assert slot == 1 and process == "slot-1" and self.first_dead
            self.restarted = True
            return {"process": process}
        assert action == "kill"
        if slot == 1:
            assert self.leader == 1 and not self.first_dead
            self.first_dead = True
            self.leader = 2
            self.term += 1
        else:
            assert slot == 0 and self.restarted and self.leader == 2
            self.owner_dead = True
        return {"process": process, "exit_code": 137}

    def relay(self, resource, timeout=15):
        return None if self.owner_dead else {"pid": 60, "start_ticks": 300}


class LeasedWebSocketTests(unittest.TestCase):
    @patch.object(probe.time, "sleep")
    def test_transfer_leader_sigkill_and_then_the_original_owner(self, _sleep):
        lab, record = FakeLeasedLab(), {}
        probe.exercise_leased(lab, lab.processes, record)
        self.assertEqual(record["kill"]["slot"], 1)
        self.assertEqual(record["opening"]["owner"], 0)
        self.assertEqual(record["socket_owner_kill"]["slot"], 0)
        self.assertEqual(record["owner_loss"]["state"]["closes"], [
            {"code": 1006, "reason": "", "was_clean": False},
        ])
        self.assertEqual(record["owner_loss"]["state"]["frames"], ["0", "1", "2", "3"])
        self.assertEqual(record["opening"]["listener"], record["survived"]["listener"])
        self.assertEqual(record["opening"]["relay"], record["survived"]["relay"])
        self.assertEqual(record["restored"]["pid"], 55)

    @patch.object(probe.time, "sleep")
    def test_owner_loss_requires_abnormal_close(self, _sleep):
        lab, record = FakeLeasedLab(), {}
        lab.close_code = 1000
        with self.assertRaises(RunnerError):
            probe.exercise_leased(lab, lab.processes, record)
        self.assertNotIn("destroyed", record)

    @patch.object(probe.time, "sleep")
    def test_first_kill_cannot_pass_after_the_physical_relay_changes(self, _sleep):
        lab, record = FakeLeasedLab(), {}
        with patch.object(lab, "relay", side_effect=[
            {"pid": 60, "start_ticks": 300}, {"pid": 60, "start_ticks": 301},
        ]), self.assertRaises(RunnerError):
            probe.exercise_leased(lab, lab.processes, record)
        self.assertNotIn("socket_owner_kill", record)


    def test_journal_requires_one_retained_restart_for_the_first_leader(self):
        process = "f" * 64
        start = event("start", process)
        kill = event("kill", process, signal="9")
        die = event("die", process, exitCode="137")
        self.assertEqual(probe.verify_journal("\n".join((start, kill, die, start)).encode(),
                                              process, restarted=True), 3)
        with self.assertRaises(RunnerError):
            probe.verify_journal("\n".join((start, kill, die)).encode(), process, restarted=True)

    def test_owner_loss_timeout_retains_each_observed_half_independently(self):
        for closed in (False, True):
            with self.subTest(closed=closed):
                lab, record, clock = FakeLeasedLab(), {}, [0]
                resource = "a" * 64
                relay = {"pid": 60, "start_ticks": 300}
                request = lab.request

                def read_socket(slot, path, timeout, **options):
                    status, response = request(slot, path, timeout, **options)
                    if path == probe.SOCKET_STATE and lab.owner_dead:
                        if not closed:
                            response["closes"] = []
                        response["ignored"] = "untrusted response field"
                    return status, response

                def observe_relay(_resource, timeout=15):
                    return None if lab.owner_dead and not closed else relay

                def sleep(seconds):
                    clock[0] += probe.PROVIDER_LEASE_SECONDS if lab.owner_dead else seconds

                with patch.object(probe.time, "monotonic", side_effect=lambda: clock[0]), \
                        patch.object(probe.time, "sleep", side_effect=sleep), \
                        patch.object(lab, "request", side_effect=read_socket), \
                        patch.object(lab, "relay", side_effect=observe_relay), \
                        self.assertRaisesRegex(RunnerError, "90-second owner lease"):
                    probe.exercise_leased(lab, lab.processes, record)

                evidence = record["failure_observation"]
                self.assertEqual(evidence["resource"], resource)
                self.assertEqual(evidence["last_socket_state"], {
                    "id": 77, "frames": ["0", "1", "2", "3"],
                    "closes": [{"code": 1006, "reason": "", "was_clean": False}] if closed else [],
                })
                self.assertEqual(evidence["last_socket_read"], "observed")
                self.assertEqual(evidence["last_socket_state_at_ms"], 0)
                self.assertEqual(evidence["last_relay"], relay if closed else None)
                if not closed:
                    self.assertEqual(evidence["socket_after_deadline"], {
                        "read": "observed", "at_ms": 90_000, "state": evidence["last_socket_state"],
                    })
                self.assertIn("close_ms" if closed else "relay_gone_ms", evidence)
                self.assertNotIn("relay_gone_ms" if closed else "close_ms", evidence)
                self.assertNotIn("owner_loss", record)
                self.assertNotIn("destroyed", record)

    def test_owner_loss_refuses_relay_removal_observed_after_deadline(self):
        lab, clock, evidence = FakeLeasedLab(), [89], {}
        lab.owner_dead = True
        lab.frames = ["0", "1", "2", "3"]
        endpoint = {"resource": "a" * 64}
        relay = {"pid": 60, "start_ticks": 300}

        def observe_relay(resource, timeout):
            clock[0] = 91
            return None

        with patch.object(probe.time, "monotonic", side_effect=lambda: clock[0]), \
                patch.object(probe.time, "sleep"), patch.object(lab, "relay", side_effect=observe_relay), \
                self.assertRaisesRegex(RunnerError, "90-second owner lease"):
            probe.await_owner_close(lab, 2, 77, lab.frames, endpoint, relay, 90, observation=evidence)

        self.assertIsNone(evidence["last_relay"])
        self.assertEqual(evidence["last_relay_at_ms"], 91_000)
        self.assertEqual(evidence["socket_after_deadline"]["at_ms"], 91_000)
        self.assertNotIn("relay_gone_ms", evidence)
        self.assertNotIn("close_ms", evidence)

    def test_owner_loss_retains_in_budget_socket_state_after_late_close(self):
        for finish_in_flight in (False, True):
            with self.subTest(finish_in_flight=finish_in_flight):
                lab, clock, evidence = FakeLeasedLab(), [88], {}
                lab.owner_dead = True
                lab.frames = ["0", "1", "2", "3"]
                endpoint = {"resource": "a" * 64}
                relay = {"pid": 60, "start_ticks": 300}
                issued = []
                request = lab.request

                def read_socket(slot, path, timeout, **options):
                    issued.append(timeout)
                    status, state = request(slot, path, timeout, **options)
                    if len(issued) == 1:
                        clock[0] = 89
                        state["closes"] = []
                    else:
                        clock[0] = 91
                    return status, state

                def sleep(seconds):
                    clock[0] = 89.5 if finish_in_flight else 90

                with patch.object(probe.time, "monotonic", side_effect=lambda: clock[0]), \
                        patch.object(probe.time, "sleep", side_effect=sleep), \
                        patch.object(lab, "request", side_effect=read_socket), \
                        self.assertRaisesRegex(RunnerError, "90-second owner lease"):
                    probe.await_owner_close(lab, 2, 77, lab.frames, endpoint, relay, 90, observation=evidence)

                self.assertEqual(issued, [2, 0.5 if finish_in_flight else 2])
                self.assertEqual(evidence["last_socket_read_at_ms"], 89_000)
                self.assertEqual(evidence["last_socket_state_at_ms"], 89_000)
                self.assertEqual(evidence["last_socket_state"]["closes"], [])
                self.assertEqual(evidence["socket_after_deadline"], {
                    "read": "observed", "at_ms": 91_000, "state": {
                        "id": 77, "frames": lab.frames,
                        "closes": [{"code": 1006, "reason": "", "was_clean": False}],
                    },
                })
                self.assertEqual(evidence["relay_gone_ms"], 88_000)
                self.assertNotIn("close_ms", evidence)

    def test_frame_observation_refuses_reordered_or_repeated_callbacks(self):
        lab = FakeLeasedLab()
        for frames in (["0", "2"], ["0", "1", "1"]):
            lab.frames = frames
            with self.assertRaises(RunnerError):
                probe.wait_frames(lab, 0, 77, ["0", "1", "2"])


class FakeGenerationLab(FakeLeasedLab):
    def __init__(self):
        super().__init__()
        self.lab = Mock()
        self.lab.docker.return_value = ""
        self.lab.run.return_value = ""
        self.started = False
        self.generation, self.socket, self.closed = 1, 76, False

    def action(self, slot, operation):
        if operation == "upgrade":
            self.socket += 1
            self.frames, self.closed = ["0"], False
            return {"id": self.socket}
        if operation == "socket-endpoint":
            return {"generation": self.generation, "hits": 1,
                    "resource": str(self.generation) * 64}
        if operation == "start":
            if self.started:
                self.generation += 1
                self.closed = True
            self.started = True
        if operation == "destroy":
            self.closed = True
        return super().action(slot, operation)

    def request(self, slot, path, timeout, **kwargs):
        if path == probe.SOCKET_STATE:
            closes = [{"code": self.close_code, "reason": "", "was_clean": False}]
            return 200, {"id": self.socket, "opened": True, "frames": list(self.frames),
                         "closes": closes if self.closed else []}
        return super().request(slot, path, timeout, **kwargs)


class LeasedGenerationTests(unittest.TestCase):
    def test_replacement_and_destroy_retire_each_exact_generation(self):
        lab, record = FakeGenerationLab(), {}
        probe.exercise_leased_generation(lab, lab.processes, record)
        self.assertTrue(record["destroyed"])
        self.assertEqual(record["replacement"]["close"]["id"], 77)
        self.assertEqual(record["destroy"]["close"]["id"], 78)
        self.assertEqual(
            [call.args[-1] for call in lab.lab.docker.call_args_list],
            ["id=" + "1" * 64, "id=" + "2" * 64],
        )
        self.assertEqual(lab.lab.run.call_count, 4)

    def test_refuses_return_while_previous_generation_still_runs(self):
        for remains in ("resource", "relay"):
            with self.subTest(remains=remains):
                lab, record = FakeGenerationLab(), {}
                if remains == "resource":
                    lab.lab.docker.return_value = "1" * 64
                else:
                    lab.lab.run.side_effect = ["", "60 (relay) S " + "0 " * 18 + "300 0"]
                with self.assertRaisesRegex(RunnerError, "old Engine resource|original relay"):
                    probe.exercise_leased_generation(lab, lab.processes, record)
                self.assertNotIn("destroyed", record)

    def test_refuses_clean_close_on_replacement(self):
        lab, record = FakeGenerationLab(), {}
        lab.close_code = 1000
        with self.assertRaisesRegex(RunnerError, "exactly one close"):
            probe.exercise_leased_generation(lab, lab.processes, record)
        self.assertNotIn("destroyed", record)


class FakeProviderRestartLab(FakeGenerationLab):
    def __init__(self):
        super().__init__()
        self.reopened = False
        self.resource_survived = False

    def restart_controller(self, original):
        self.calls.append(("controller-stop",))
        self.calls.append(("controller-start",))
        self.reopened, self.closed = True, True
        return {"container": "controller", "before": original,
                "after": self.process_state("controller")}

    def process_state(self, process):
        if self.reopened and process == "controller":
            return {"running": True, "exit_code": 0, "pid": 45}
        if process == "1" * 64:
            return {"running": self.resource_survived, "exit_code": 0,
                    "pid": 51 if self.resource_survived else 0}
        return super().process_state(process)


class ProviderRestartTests(unittest.TestCase):
    def test_controller_reopens_exact_container_and_checks_process_start(self):
        lab = probe.PortLab.__new__(probe.PortLab)
        lab.allow_reopen = True
        lab.prefix = "10.231.4"
        lab.containers = {"port-controller": "c" * 64}
        lab.lab = Mock()
        original = {"running": True, "exit_code": 0, "pid": 30}
        stopped = {"running": False, "exit_code": 0, "pid": 0}
        lab.process_state = Mock(side_effect=[original, stopped, original])
        ready = probe.CONTROLLER_READY + "10.231.4.3:7801"
        lab.lab.docker.side_effect = [ready, "", "", f"{ready}\n{ready}"]
        lab.lab.run.side_effect = ["30 (controller) S " + "0 " * 18 + f"{start} 0" for start in (300, 301)]
        reopened = lab.restart_controller(original)
        self.assertEqual(reopened["before"]["start_ticks"], 300)
        self.assertEqual(reopened["after"]["start_ticks"], 301)
        stop, start = [call.args for call in lab.lab.docker.call_args_list][1:3]
        self.assertEqual(stop, ("stop", "--time", "60", "c" * 64))
        self.assertEqual(start, ("start", "c" * 64))

    def test_restart_retires_socket_and_keeps_the_original_voters(self):
        lab, record = FakeProviderRestartLab(), {}
        probe.exercise_provider_restart(lab, lab.processes, record)
        self.assertEqual(record["provider_restart"]["before"]["pid"], 30)
        self.assertEqual(record["provider_restart"]["after"]["pid"], 45)
        self.assertEqual(record["provider_close"]["socket"]["closes"],
                         [{"code": 1006, "reason": "", "was_clean": False}])
        self.assertEqual(lab.lab.run.call_count, 2)
        self.assertTrue(record["destroyed"])
        self.assertEqual(lab.calls[-4:], [("controller-stop",), ("controller-start",),
                                         ("destroy", 0), ("verified-provider-cleanup",)])

    def test_retained_backend_must_fence_the_original_resource(self):
        lab, record = FakeProviderRestartLab(), {}
        lab.resource_survived = True
        with self.assertRaisesRegex(RunnerError, "did not fence"):
            probe.exercise_provider_restart(lab, lab.processes, record)
        self.assertNotIn(("destroy", 0), lab.calls)

    def test_docker_journal_requires_two_clean_controller_lifetimes(self):
        controller, peer = "e" * 64, "b" * 64
        started, died = event("start", controller), event("die", controller, exitCode="0")
        other = event("die", peer, exitCode="137")
        probe.verify_provider_restart("\n".join((started, died, other, started, died)).encode(), controller)
        for entries in ((started, died), (started, event("die", controller, exitCode="137"), started, died),
                        (started, died, started, died, started, died)):
            with self.subTest(entries=entries), self.assertRaisesRegex(RunnerError, "exactly one retained"):
                probe.verify_provider_restart("\n".join(entries).encode(), controller)


class FakeCleanCloseLab(FakeLeasedLab):
    def __init__(self):
        super().__init__()
        self.socket, self.upgrades = 76, 0
        self.reason = None
        self.witnesses = []

    def action(self, slot, operation):
        if operation in ("upgrade-peer-close", "upgrade-cell-close"):
            self.socket += 1
            self.upgrades += 1
            self.frames = ["0"]
            self.reason = "peer" if operation == "upgrade-peer-close" else None
            if self.reason is not None:
                self.witnesses.append(self.reason)
            return {"id": self.socket}
        if operation == "socket-endpoint":
            return {"generation": 1, "hits": self.upgrades, "resource": "a" * 64}
        if operation == "close":
            self.reason = "cell"
            self.witnesses.append(self.reason)
            return {"id": self.socket}
        return super().action(slot, operation)

    def request(self, slot, path, timeout, **kwargs):
        if path == probe.SOCKET_STATE:
            closes = [] if self.reason is None else [{"code": 1000, "reason": self.reason, "was_clean": True}]
            return 200, {"id": self.socket, "opened": True, "frames": self.frames, "closes": closes}
        return super().request(slot, path, timeout, **kwargs)

    def websocket_close_witnesses(self, resource, timeout):
        assert resource == "a" * 64 and timeout > 0
        return list(self.witnesses)


class CleanCloseTests(unittest.TestCase):
    def test_requires_distinct_callbacks_and_server_witnesses(self):
        lab, record = FakeCleanCloseLab(), {}
        probe.exercise_leased_close(lab, lab.processes, record)
        self.assertEqual(record["close"]["peer"]["id"], 77)
        self.assertEqual(record["close"]["cell"]["id"], 78)
        self.assertEqual(record["close"]["peer"]["closes"][0]["reason"], "peer")
        self.assertEqual(record["close"]["cell"]["closes"][0]["reason"], "cell")
        self.assertEqual(record["close"]["server"], ["peer", "cell"])
        self.assertTrue(record["destroyed"])

    def test_duplicate_physical_close_is_refused(self):
        lab, record = FakeCleanCloseLab(), {}
        with patch.object(lab, "websocket_close_witnesses", side_effect=[["peer"], ["peer", "peer"]]):
            with self.assertRaisesRegex(RunnerError, "Unexpected server close"):
                probe.exercise_leased_close(lab, lab.processes, record)
        self.assertNotIn("destroyed", record)


class FakeInvocationRelayLab(FakeLeasedLab):
    def __init__(self, refusal=503):
        super().__init__()
        self.refusal = refusal
        self.hits = 0
        self.opened = threading.Event()
        self.transferred = threading.Event()

    def request(self, slot, path, timeout, **kwargs):
        result = super().request(slot, path, timeout, **kwargs)
        if path == "/transfer/probe":
            self.transferred.set()
        return result

    def action(self, slot, operation):
        if operation == "invocation-relays":
            assert slot == self.leader
            self.hits += 1
            return {"tcp": "0", "websocket": "1"}
        if operation == "socket-endpoint":
            return {"generation": 1, "hits": self.hits, "resource": "a" * 64}
        return super().action(slot, operation)

    def command(self, slot, operation, client, sequence, timeout_ms):
        assert slot == 0 and operation == "hold-invocation-relays"
        assert sequence == 1 and timeout_ms == probe.HELD_INVOCATION_MS
        self.hits += 1
        self.opened.set()
        assert self.transferred.wait(5), "Test driver did not transfer leadership"
        return self.refusal, {"failure": "NotReady", "ambiguous": False}

    def relays(self, resource, timeout):
        if self.opened.is_set() and not self.transferred.is_set():
            return [{"pid": pid, "start_ticks": 300} for pid in (60, 61)]
        return []

    def websocket_upgrades(self, resource, timeout):
        return self.hits


class InvocationRelayTests(unittest.TestCase):
    def test_counts_both_relay_commands_with_their_physical_start_times(self):
        lab = probe.PortLab.__new__(probe.PortLab)
        lab.lab = Mock()
        lab.lab.docker.return_value = "\n".join([
            "PID COMMAND",
            "61 /bin/busybox nc 127.0.0.1 8080",
            "70 /bin/busybox nc -v 127.0.0.1 8081",
            "60 /bin/busybox nc -v 127.0.0.1 8080",
            "71 /bin/busybox nc 127.0.0.1 8080 -w 5",
        ])
        def read_stat(command, *, timeout):
            pid = int(command.split()[3].split("/")[2])
            ticks = {60: 400, 61: 401}[pid]
            return f"{pid} (busybox relay) S " + "0 " * 18 + f"{ticks} 0"

        lab.lab.run.side_effect = read_stat
        self.assertEqual(lab.relays("a" * 64, 3), [
            {"pid": 60, "start_ticks": 400},
            {"pid": 61, "start_ticks": 401},
        ])
        self.assertEqual(
            [call.args[0].split()[3].removesuffix(";") for call in lab.lab.run.call_args_list],
            ["/proc/60/stat", "/proc/61/stat"],
        )

    def test_pending_relay_cut_preserves_an_early_public_refusal(self):
        pending = Future()
        pending.set_result((504, {"failure": "DeadlineExceeded", "ambiguous": True}))
        lab = Mock()
        with self.assertRaisesRegex(RunnerError, "HTTP 504, failure 'DeadlineExceeded', ambiguous True"):
            probe.wait_relays(lab, "resource", 2, probe.time.monotonic() + 1, pending=pending)
        lab.relays.assert_not_called()

    def test_term_change_ends_both_relays_with_every_process_alive(self):
        lab, record = FakeInvocationRelayLab(), {}
        probe.exercise_invocation_relays(lab, lab.processes, record)
        self.assertEqual([relay["pid"] for relay in record["before"]["relays"]], [60, 61])
        self.assertEqual(record["transfer"]["voters"][1]["term"], 4)
        self.assertEqual(record["transfer"]["endpoint"]["hits"], 2)
        self.assertEqual(record["after"]["endpoint"]["hits"], 3)
        self.assertTrue(record["destroyed"])
        self.assertFalse(any(call[0] == "kill" for call in lab.calls))

    def test_a_late_success_from_the_original_invocation_refuses_the_probe(self):
        lab, record = FakeInvocationRelayLab(refusal=200), {}
        with self.assertRaisesRegex(RunnerError, "public refusal"):
            probe.exercise_invocation_relays(lab, lab.processes, record)
        self.assertNotIn("after", record)

    def test_relay_processes_alone_do_not_start_the_cut(self):
        lab, record = FakeInvocationRelayLab(), {}
        with patch.object(lab, "websocket_upgrades", side_effect=[1, 2]) as hits:
            probe.exercise_invocation_relays(lab, lab.processes, record)
        self.assertEqual(hits.call_count, 2)
        self.assertTrue(record["destroyed"])

    def test_transfer_waits_for_the_intended_voter_to_apply_the_leader_floor(self):
        class SlowTarget(FakeInvocationRelayLab):
            candidate_reads = 0

            def request(self, slot, path, timeout, **kwargs):
                status, response = super().request(slot, path, timeout, **kwargs)
                if path == "/observe/probe" and slot == 1 and self.opened.is_set() and self.term == 3:
                    self.candidate_reads += 1
                    if self.candidate_reads == 1:
                        response["applied"] -= 1
                if path == "/transfer/probe":
                    assert self.candidate_reads == 2
                return status, response

        lab = SlowTarget()
        probe.exercise_invocation_relays(lab, lab.processes, {})


class FakeOutboundLab(FakeLab):
    def __init__(self, *, stale_rule=False, reused_ca=False, replaced_app=False, restart_on_confirmation=False):
        super().__init__()
        self.stale_rule = stale_rule
        self.reused_ca = reused_ca
        self.replaced_app = replaced_app
        self.restart_on_confirmation = restart_on_confirmation
        self.confirmed = False

    def outbound(self, slot, operation):
        assert slot == (2 if self.killed else 1)
        self.calls.append(("outbound", operation, slot))
        if operation == "install-http" and not self.killed:
            self.confirmed = True
        if operation == "unconfigured" and self.stale_rule:
            raise RunnerError("an old outbound rule served after claim revocation")
        ca = ("b" if self.killed and not self.reused_ca else "a") * 64
        return {"generation": 1, "resource": "a" * 64,
                "ca_sha256": ca if operation == "https" else None}

    def application_process(self, resource):
        restarts = int(self.confirmed and self.restart_on_confirmation) + int(self.killed and self.replaced_app)
        return {"resource": resource, "pid": 51 + restarts, "start_ticks": 300 + restarts}


class OutboundInterceptionTests(unittest.TestCase):
    def test_pins_the_confirmed_scaffold_at_the_kill_cut(self):
        lab, record = FakeOutboundLab(restart_on_confirmation=True), {}
        probe.exercise_outbound(lab, lab.processes, record)
        before, after = record["before"]["application"], record["after"]["application"]
        self.assertEqual(before, {"resource": "a" * 64, "pid": 52, "start_ticks": 301})
        self.assertEqual(before, after)

    def test_old_rules_refuse_then_new_claim_intercepts_with_a_fresh_ca(self):
        lab, record = FakeOutboundLab(), {}
        probe.exercise_outbound(lab, lab.processes, record)
        self.assertEqual([call for call in lab.calls if call[0] != "http"], [
            ("outbound", "start", 1), ("outbound", "install-http", 1), ("outbound", "http", 1),
            ("outbound", "install-https", 1), ("outbound", "https", 1), ("kill", 1),
            ("outbound", "unconfigured", 2), ("outbound", "install-http", 2),
            ("outbound", "http", 2), ("outbound", "install-https", 2), ("outbound", "https", 2),
            ("destroy", 2), ("verified-provider-cleanup",),
        ])
        self.assertEqual(record["before"]["application"], record["after"]["application"])
        self.assertNotEqual(record["before"]["ca_sha256"], record["after"]["ca_sha256"])

    def test_probe_refuses_stale_authority_ca_reuse_and_changed_engine_process(self):
        for overrides, error in (
            ({"stale_rule": True}, "old outbound rule"),
            ({"reused_ca": True}, "reused the old provider CA"),
            ({"replaced_app": True}, "preserve the running Engine application"),
        ):
            with self.subTest(overrides=overrides):
                lab, record = FakeOutboundLab(**overrides), {}
                with self.assertRaisesRegex(RunnerError, error):
                    probe.exercise_outbound(lab, lab.processes, record)
                self.assertNotIn("destroyed", record)
                if overrides.get("replaced_app"):
                    self.assertEqual(record["before"]["application"]["pid"], 51)
                    self.assertEqual(record["after"]["application"]["pid"], 52)
