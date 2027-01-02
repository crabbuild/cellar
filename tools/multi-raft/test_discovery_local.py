# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import asyncio
import copy
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import discovery_evidence as evidence
from discovery_local import Agent, run, together


def snapshot(epoch):
    names = ["node-0", "node-1", "node-2"]
    if epoch is None:
        return {node: dict(status="Disabled", session=None, peers=[], inbound=None)
                for node in names}
    sessions = {node: f"{epoch*10+i:032x}" for i, node in enumerate(names)}
    return {node: dict(status="Published", session=sessions[node],
                       peers=[peer for peer in names if peer != node],
                       inbound=[names[i-1], sessions[names[i-1]]]) for i, node in enumerate(names)}


def trial(active):
    plan = evidence.schedule(607, 1, 2)
    starts = [dict(node=f"node-{node}", pid=100+i, generation=f"g{i}", started_us=i)
              for i, node in enumerate([0, 1, 2, 1])]
    windows = {}
    for name in evidence.WINDOWS:
        requests = plan[name]["node-0"]
        ledger = {"node-1": [], "node-2": []}
        if name == "first":
            del ledger["node-2"]
        if name == "crashed":
            del ledger["node-1"]
        missing = name == "directory_off"
        if missing:
            calls = [dict(issued=requests[0], error="Unavailable", outcome="not_committed", us=1)]
        else:
            ledger["node-1" if name in ("first", "replacement") else "node-2"] = requests.copy()
            generation = {"first": "g1", "replacement": "g3"}.get(name, "g2")
            calls = [dict(issued=key, id=key, generation=generation,
                          completed_us=10, us=2) for key in requests]
        before = {key: dict.fromkeys(evidence.COUNTERS, 0) for key in ["node-0", *ledger]}
        after = copy.deepcopy(before)
        after["node-0"].update(get=3, directory_reads=len(requests), blocked=int(missing))
        windows[name] = dict(calls={"node-0": calls}, receipts=ledger, before=before, after=after)
    barriers = {label: dict(wait_us=1, snapshot=snapshot(i if active and label != "disabled" else None))
                for i, label in enumerate(evidence.BARRIERS, start=1)}
    for name, label in zip(evidence.WINDOWS, (None, "initial", "initial", "disabled",
                                             "resumed", "resumed", None, "replaced")):
        if label:
            sessions = {node: row["session"] for node, row in barriers[label]["snapshot"].items()}
            windows[name].update(before_sessions=sessions, after_sessions=sessions.copy())
    return dict(schedule=plan, windows=windows, barriers=barriers, starts=starts, reaped=True,
                killed=101, stopped=[100, 102, 103], crash_us=4, restore_us=3)


class DiscoveryEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.active = trial(True)
        self.windows = self.active["windows"]
        self.report = dict(config=dict(nodes=3, callers=1, calls=2, seed=607),
                           environment="local-loopback", machines=1, multi_machine_gate="open",
                           trials=dict(active=self.active, targeted=trial(False)))

    def reject(self, reason):
        with self.assertRaisesRegex(ValueError, reason):
            evidence.verify(self.report)

    def test_both_modes_account_for_expected_refusals_separately(self):
        summary = evidence.verify(self.report)
        for windows in summary.values():
            self.assertEqual(windows["steady"]["reads_per_success"], 1.5)
            self.assertEqual(windows["steady"]["caller_directory_reads_per_success"], 1)
            self.assertEqual(windows["steady"]["verified"], 2)
            self.assertEqual(windows["directory_off"]["refused"], 1)
            self.assertIsNone(windows["directory_off"]["reads_per_success"])
            self.assertEqual(windows["crashed"]["first_success_us"], 6)

    def test_local_artifact_cannot_claim_distributed_support(self):
        self.report["multi_machine_gate"] = "closed"
        self.reject("cannot qualify")

    def test_missing_control(self):
        del self.report["trials"]["targeted"]
        self.reject("paired trial")

    def test_missing_starter(self):
        self.active["starts"].pop()
        self.reject("starter inventory")

    def test_silent_request_loss(self):
        self.windows["steady"]["calls"]["node-0"].pop()
        self.windows["steady"]["receipts"]["node-2"].pop()
        self.reject("schedule mismatch")

    def test_duplicate_dispatch(self):
        self.windows["steady"]["receipts"]["node-2"].append("steady-0-0")
        self.reject("receipt mismatch")

    def test_late_dispatch_after_refusal(self):
        self.windows["directory_off"]["receipts"]["node-2"].append("directory_off-0-0")
        self.reject("receipt mismatch")

    def test_ambiguous_failure_is_not_a_safe_refusal(self):
        self.windows["directory_off"]["calls"]["node-0"][0]["outcome"] = "unknown"
        self.reject("before dispatch")

    def test_fault_must_reach_the_directory(self):
        self.windows["directory_off"]["after"]["node-0"]["blocked"] = 0
        self.reject("directory evidence")

    def test_old_generation_after_replacement(self):
        self.windows["replacement"]["calls"]["node-0"][0]["generation"] = "g1"
        self.reject("wrong identity")

    def test_drained_handler_is_ineligible(self):
        self.windows["drained"]["calls"]["node-0"][0]["generation"] = "g1"
        self.reject("wrong identity")

    def test_stale_authenticated_inbound(self):
        self.active["barriers"]["initial"]["snapshot"]["node-1"]["inbound"][1] = "f"*32
        self.reject("incomplete or stale")

    def test_reused_session(self):
        self.active["barriers"]["replaced"] = self.active["barriers"]["resumed"]
        self.reject("stale discovery session")

    def test_suspended_listener_cannot_count_as_active(self):
        self.active["barriers"]["initial"]["snapshot"] = snapshot(None)
        self.reject("incomplete or stale")

    def test_unreaped_process(self):
        self.active["reaped"] = False
        self.reject("unreaped")

    def test_loss_of_gossip_during_the_active_measurement(self):
        self.windows["steady"]["after_sessions"]["node-0"] = None
        self.reject("session changed")

    def test_replay_recomputes_summary(self):
        self.report.update(format=1, passed=True, summary=evidence.verify(self.report))
        evidence.replay(self.report)
        self.report["summary"]["active"]["steady"]["verified"] += 1
        with self.assertRaisesRegex(ValueError, "differs"):
            evidence.replay(self.report)

    def test_counter_rollback(self):
        self.windows["steady"]["before"]["node-0"]["get"] = 4
        self.reject("invalid counter")


class ProcessTests(unittest.IsolatedAsyncioTestCase):
    async def run_incomplete(self, interrupt):
        # Use a real subprocess and pipe, without requiring the Rust binary.
        create = asyncio.create_subprocess_exec
        started = asyncio.Event()
        children = []

        async def spawn(_, mode, *args, **kwargs):
            code = "pass" if mode == "provision" else (
                "import time; time.sleep(60)" if interrupt else "raise SystemExit(3)")
            child = await create(sys.executable, "-c", code, **kwargs)
            children.append(child)
            if mode != "provision":
                started.set()
            return child

        args = SimpleNamespace(agent=None, output=Path("unused.json"))
        report = dict(config=dict(nodes=3, callers=1, calls=2, seed=607), trials={})
        with patch("discovery_local.asyncio.create_subprocess_exec", spawn):
            task = asyncio.create_task(run(args, report))
            await asyncio.wait_for(started.wait(), 5)
            if interrupt:
                task.cancel()
            with self.assertRaises(asyncio.CancelledError if interrupt else ValueError):
                await asyncio.wait_for(task, 5)
        trial_row = report["trials"]["active"]
        self.assertTrue(trial_row["reaped"])
        self.assertEqual(trial_row["starts"][0]["pid"], children[-1].pid)
        self.assertTrue(all(proc.returncode is not None for proc in children))
        self.assertNotIn("summary", report)

    async def test_interrupted_join_preserves_evidence_and_reaps(self):
        await self.run_incomplete(True)

    async def test_failed_join_preserves_evidence_and_reaps(self):
        await self.run_incomplete(False)

    async def test_failure_waits_for_siblings(self):
        finished = []

        async def sibling():
            await asyncio.sleep(0)
            finished.append(True)

        async def failure():
            raise ValueError("failed")

        with self.assertRaisesRegex(ValueError, "failed"):
            await together([failure(), sibling()])
        self.assertEqual(finished, [True])

    async def test_disconnected_process_is_reaped(self):
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-c", "import sys; sys.exit(3)", stdout=asyncio.subprocess.PIPE)
        agent = Agent(process)
        try:
            with self.assertRaisesRegex(ValueError, "disconnected"):
                await agent.read(5)
        finally:
            self.assertEqual(await agent.kill(), 3)
