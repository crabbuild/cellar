# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Port fault proof and SDK choreography without Docker or RustFS."""

import json
import subprocess
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

import primitive_port_probe as probe
from primitive_lab import RunnerError


def observation(slot, term, leader, committed):
    return {
        "namespace": "probe", "group": "05" * 16, "incarnation": "04" * 16,
        "membership_revision": 1, "member": slot + 1, "term": term,
        "leader": leader + 1, "committed": committed, "ready": True,
    }


def event(action, process, **attributes):
    return json.dumps({"Type": "container", "Action": action,
                       "Actor": {"ID": process, "Attributes": attributes}})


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
        for slot in range(3):
            disk = f"/guest/slot-{slot}"
            self.assertIn(f"install -m 600 -- /guest/run/port-controller/state/clients/slot-{slot}.json "
                          f"{disk}/container-controller.json", lab.lab.shell)
            data, mode = lab.lab.files[disk]["config.json"]
            self.assertEqual(json.loads(data)["container_controller"], f"{disk}/container-controller.json")
            self.assertEqual(mode, 0o600)
            self.assertEqual(set(lab.lab.files[disk]), {"config.json"})
