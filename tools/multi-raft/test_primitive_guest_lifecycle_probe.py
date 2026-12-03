# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import threading
import unittest
from unittest.mock import patch

import primitive_guest_lifecycle_probe as probe


class GuestLifecycleProbeTests(unittest.TestCase):
    def exercise(self, final, held_exit=52):
        started = threading.Event()
        killed = threading.Event()
        history = "probe/" + "a" * 32 + "/" + "b" * 32
        processes = [{"id": f"{slot}" * 64} for slot in range(3)]

        class Platform:
            def control_voter(self, action, slot, process):
                assert (action, slot, process) == ("kill", 1, processes[1]["id"])
                assert started.is_set()
                killed.set()
                return {"process": process, "exit_code": 137}

        def request(_, slot, path, *, method="GET", observer=False, payload=None):
            after = killed.is_set()
            if observer:
                assert path == "/observe/lifecycle-owner"
                assert not after or slot != 1
                return 0, 200, {"slot": slot, "history": history, "member": slot + 1,
                                "leader": 1 if after else 2, "term": 2 if after else 1,
                                "applied": 8 if after else 7, "cells": 1, "ready": True}
            if path == "/lifecycle/hold":
                assert slot == 1 and method == "POST"
                started.set()
                assert killed.wait(2)
                return held_exit, None, None
            if path == "/lifecycle/ready":
                assert slot == (0 if after else 1)
                return 0, 200, not after and started.wait(1)
            if path == "/lifecycle/neighbor":
                assert slot == 0 and method == "POST" and started.is_set() and not after
                return 0, 200, "held"
            if path == "/lifecycle/state":
                return 0, 200, final if after else probe.EMPTY
            if path == "/peer-cells/one":
                assert (after and method == "GET" and slot == 0
                        or not after and method == "POST" and slot == 2
                        and payload == {"id": "peer", "delta": 5})
                return 0, 200, {"count": 5, "writes": 1}
            raise AssertionError(path)

        record = {}
        with patch.object(probe, "request", request):
            probe.exercise(Platform(), processes, record)
        return record

    def test_pairs_selected_owner_kill_with_higher_term_and_exact_readback(self):
        record = self.exercise(probe.PARKED)
        self.assertEqual(record["kill"]["exit_code"], 137)
        self.assertEqual(record["successor"]["term"], 2)
        self.assertEqual(record["held_transport_exit"], 52)
        self.assertEqual(record["state"], probe.PARKED)

    def test_refuses_a_missing_post_checkpoint_write(self):
        with self.assertRaisesRegex(probe.RunnerError, "lost a checkpoint"):
            self.exercise({**probe.PARKED, "neighbor": None})

    def test_refuses_a_timeout_as_evidence_of_transport_loss(self):
        with self.assertRaisesRegex(probe.RunnerError, "did not lose its response"):
            self.exercise(probe.PARKED, held_exit=28)
