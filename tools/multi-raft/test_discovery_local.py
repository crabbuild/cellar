# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import asyncio
import copy
import itertools
import json
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import discovery_evidence as evidence
import discovery_managed as managed
from discovery_local import Agent, run, together
from discovery_relay import Relay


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
    starts = [dict(node=f"node-{node}", pid=100+i, generation=f"g{i}", started_us=i,
                   fences=0, failed_seals=0)
              for i, node in enumerate([0, 1, 2, 1])]
    windows = {}
    for name in plan:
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
            ledger["node-1" if name in ("first", "hot", "stall", "replacement") else "node-2"] = requests.copy()
            generation = {"first": "g1", "hot": "g1", "stall": "g1", "replacement": "g3"}.get(name, "g2")
            calls = [dict(issued=key, id=key, generation=generation,
                          sent_us=2, completed_us=10, us=2) for key in requests]
        before = {key: dict.fromkeys(evidence.COUNTERS, 0) for key in ["node-0", *ledger]}
        after = copy.deepcopy(before)
        after["node-0"].update(get=5, directory_reads=2 * len(requests) if not missing else 1, blocked=int(missing))
        windows[name] = dict(calls={"node-0": calls}, receipts=ledger, resume_us=6, before=before, after=after)
    barriers = {label: dict(wait_us=1, snapshot=snapshot(i if active and label != "disabled" else None))
                for i, label in enumerate(evidence.BARRIERS, start=1)}
    for name, label in zip(plan, (None, "initial", "initial", "disabled",
                                             "resumed", "resumed", "resumed", "resumed", None, "replaced")):
        if label:
            sessions = {node: row["session"] for node, row in barriers[label]["snapshot"].items()}
            windows[name].update(before_sessions=sessions, after_sessions=sessions.copy())
    return dict(schedule=plan, windows=windows, barriers=barriers, starts=starts, reaped=True,
                clock=dict(samples=2, range_ns=0, gap_ns=1),
                interruption=dict(issued="interrupt-after-entry", entries=["interrupt-after-entry"],
                                  other_receipts={"node-2": []},
                                  response=dict(error="Unavailable", outcome="unknown")),
                shutdown=[dict(pid=pid, exit=0, report=dict(stopped=True, log_quiesced=True,
                                                           durability_closed=True))
                          for pid in (100, 102, 103)],
                killed=101, crash_us=4, restore_us=3)


class DiscoveryEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.active = trial(True)
        self.windows = self.active["windows"]
        self.report = dict(config=dict(nodes=3, callers=1, calls=2, seed=607, store="sqlite", order=list(evidence.MODES)),
                           environment="local-loopback", machines=1, multi_machine_gate="open",
                           trials=dict(active=self.active, targeted=trial(False)))

    def reject(self, reason):
        with self.assertRaisesRegex(ValueError, reason):
            evidence.verify(self.report)

    def test_both_modes_account_for_expected_refusals_separately(self):
        summary = evidence.verify(self.report)
        for windows in summary.values():
            self.assertEqual(windows["steady"]["reads_per_success"], 2.5)
            self.assertEqual(windows["steady"]["caller_directory_reads_per_success"], 2)
            self.assertEqual(windows["steady"]["verified"], 2)
            self.assertEqual(windows["directory_off"]["refused"], 1)
            self.assertIsNone(windows["directory_off"]["reads_per_success"])
            self.assertEqual(windows["crashed"]["first_success_us"], 6)

    def test_bursts_require_fresh_reads_per_wave_and_individual_receipts(self):
        plan = evidence.schedule(607, 1, 2, burst=2)
        requests = plan.pop("burst")
        self.assertEqual(plan, self.active["schedule"])
        row = copy.deepcopy(self.windows["hot"])
        for call, issued in zip(row["calls"]["node-0"], requests["node-0"]):
            call.update(issued=issued, id=issued)
        row["receipts"]["node-1"] = list(reversed(requests["node-0"]))
        row["after"]["node-0"]["directory_reads"] = 2
        args = ("burst", requests, row, {"node-1": "g1"}, {"node-1", "node-2"})
        self.assertEqual(evidence.check_window(*args, width=2)["verified"], 2)
        with self.assertRaisesRegex(ValueError, "authoritative"):
            evidence.check_window(*args)
        row["receipts"]["node-1"].pop()
        with self.assertRaisesRegex(ValueError, "receipt"):
            evidence.check_window(*args, width=2)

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

    def test_failed_seal_cannot_be_counted_as_a_clean_stop(self):
        self.active["starts"][0]["failed_seals"] = 1
        self.reject("failed log seal")

    def test_missing_quiescence_proof(self):
        self.active["shutdown"][0]["report"]["log_quiesced"] = False
        self.reject("shutdown proof")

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
        self.windows["steady"]["before"]["node-0"]["get"] = 6
        self.reject("invalid counter")


    def test_replayed_interrupted_call(self):
        self.active["interruption"]["other_receipts"]["node-2"] = ["interrupt-after-entry"]
        self.reject("lost reply")

    def test_safe_refusal_after_handler_entry(self):
        self.active["interruption"]["response"]["outcome"] = "not_committed"
        self.reject("lost reply")

    def test_missing_authority_confirmation(self):
        self.windows["steady"]["after"]["node-0"]["directory_misses"] = 1
        self.reject("missing authoritative checks")

    def test_stall_must_overlap_call(self):
        self.windows["stall"]["resume_us"] = 11
        self.reject("stalled provider")

    def test_time_jump(self):
        self.active["clock"]["range_ns"] = 700_000_000
        self.reject("Clock variation")

    def versioned(self):
        self.report["config"]["store"] = "rustfs"
        for row in self.report["trials"].values():
            row["provider"] = dict(directory_versions=3, directory_bytes=200, directory_reads=50)
            row["versions"] = dict(versions=3, current_bytes=120, historical_bytes=80)
            for window in row["windows"].values():
                counts = window["after"]["node-0"]
                window["provider"] = dict(directory_reads=counts["directory_reads"] - counts["blocked"])
        evidence.verify(self.report)

    def test_missing_historical_bytes(self):
        self.versioned()
        self.active["versions"]["historical_bytes"] = 0
        self.reject("publication versions")

    def test_missing_provider_read(self):
        self.versioned()
        self.windows["steady"]["provider"]["directory_reads"] -= 1
        self.reject("unreconciled directory")

    def test_single_caller_outage_is_isolated(self):
        plan = evidence.schedule(607, 2, 4)["isolated"]
        row = copy.deepcopy(self.windows["directory_off"])
        row["calls"]["node-0"][0]["issued"] = "isolated-0-0"
        row["calls"]["node-1"] = [dict(issued="isolated-1-0", id="isolated-1-0",
                                        generation="g2", us=1)]
        del row["receipts"]["node-1"]
        row["receipts"]["node-2"] = ["isolated-1-0"]
        row["after"]["node-1"].update(get=2, directory_reads=2)
        results = evidence.check_window("isolated", plan, row, {"node-2": "g2"}, {"node-2"})
        self.assertEqual((results["verified"], results["refused"]), (1, 1))
        row["after"]["node-1"]["blocked"] = 1
        with self.assertRaisesRegex(ValueError, "directory evidence"):
            evidence.check_window("isolated", plan, row, {"node-2": "g2"}, {"node-2"})


class ManagedTests(unittest.TestCase):
    def test_renamed_case_cannot_be_hidden_by_successful_exit(self):
        record = {}
        result = SimpleNamespace(returncode=0, stdout="  PASS [1s] cellule one", stderr="")
        with patch.object(managed.subprocess, "run", return_value=result) as runner:
            with self.assertRaisesRegex(ValueError, "unverified.*two"):
                managed.execute(("--lib",), ("one", "two"), {}, record)
        self.assertIn("--no-fail-fast", runner.call_args.args[0])
        self.assertEqual(record["passed"], ["one"])
        self.assertEqual(record["unverified"], ["two"])

    def test_exact_paired_matrix(self):
        samples = []
        for mode, path, count in itertools.product(("active", "targeted_only"),
                                                   ("ExactConnect", "NamedConnect", "NamedRpc"),
                                                   (1, 4, 3)):
            row = dict(mode=mode, path=path, providers=count, scheduled=120, verified=120,
                       callers=1, failed=0, shared_reads=True, hits=[120 // count] * count,
                       p50_us=1, p95_us=2, p99_us=3, elapsed_us=120, get_head=1)
            samples.append("named discovery " + json.dumps(row))
        self.assertEqual(len(managed.measurements("\n".join(samples))), 18)
        with self.assertRaisesRegex(ValueError, "incomplete"):
            managed.measurements("\n".join(samples[:-1]))
        with self.assertRaisesRegex(ValueError, "duplicate"):
            managed.measurements("\n".join(samples + samples))


class ProcessTests(unittest.IsolatedAsyncioTestCase):
    async def test_relay_impairs_only_the_selected_inbound_stream(self):
        async def echo(reader, writer):
            try:
                writer.write(await reader.read(100))
                await writer.drain()
            finally:
                writer.close()

        relay = Relay()
        bind, public = map(int, (await relay.start()).split(","))
        try:
            async with await asyncio.start_server(echo, "127.0.0.1", bind):
                for phase in ("delay", "drop", "heal"):
                    await relay.phase(phase, False)
                    reader, writer = await asyncio.open_connection("127.0.0.1", public)
                    try:
                        writer.write(b"opaque")
                        try:
                            data = await asyncio.wait_for(reader.read(100), 2)
                        except ConnectionResetError:
                            data = b""
                        self.assertEqual(data, b"" if phase == "drop" else b"opaque")
                    finally:
                        writer.close()
                    await asyncio.wait_for(relay.phase(phase, True), 1)
        finally:
            await relay.close()
        self.assertFalse(relay.tasks)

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
