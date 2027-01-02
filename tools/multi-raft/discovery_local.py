#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Run paired ordinary Fleet trials on one host. Never closes the distributed gate."""

import argparse
import asyncio
import hashlib
import json
from pathlib import Path
import resource
import signal
import subprocess
import sys
import tempfile
import time

from discovery_evidence import MODES, converged, require, schedule, verify


ROOT = Path(__file__).resolve().parents[2]


def micros():
    return time.monotonic_ns() // 1000


def child_cpu_us():
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return round(1_000_000 * (usage.ru_utime + usage.ru_stime))


async def together(tasks):
    """Complete all issued operations before transferring process ownership."""
    results = await asyncio.gather(*tasks, return_exceptions=True)
    for result in results:
        if isinstance(result, BaseException):
            raise result
    return results


class Agent:
    def __init__(self, process):
        self.process = process

    async def read(self, timeout):
        line = await asyncio.wait_for(self.process.stdout.readline(), timeout)
        require(line, f"agent {self.process.pid} disconnected")
        return json.loads(line)

    async def command(self, op, **fields):
        self.process.stdin.write(json.dumps(dict(op=op, **fields)).encode() + b"\n")
        await asyncio.wait_for(self.process.stdin.drain(), 5)
        return await self.read(20 if op != "call" else 6)

    async def change(self, op, enabled):
        require(await self.command(op, enabled=enabled) == {"ok": True}, f"{op} not confirmed")

    async def kill(self):
        if self.process.returncode is None:
            try:
                self.process.kill()
            except ProcessLookupError:
                pass
        return await asyncio.wait_for(self.process.wait(), 10)

    async def stop(self):
        reply = await self.command("stop")
        require(reply == {"stopped": True} and await asyncio.wait_for(self.process.wait(), 10) == 0,
                "graceful stop failed")
        return self.process.pid


class Trial:
    def __init__(self, binary, root, mode, config, evidence):
        self.binary, self.root, self.mode = binary, root, mode
        self.nodes, self.callers = config["nodes"], config["callers"]
        self.agents = {}
        self.children = []
        self.evidence = evidence
        self.plan = schedule(config["seed"], self.callers, config["calls"])
        evidence.update(starts=[], barriers={}, windows={}, stopped=[], schedule=self.plan)

    async def start(self, slot):
        name = f"node-{self.callers if slot == self.nodes else slot}"
        entry = dict(node=name, slot=slot, started_us=micros() - self.begin)
        self.evidence["starts"].append(entry)
        proc = await asyncio.create_subprocess_exec(
            self.binary, self.mode, self.root, str(self.nodes), str(self.callers), str(slot),
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            limit=1024 * 1024)
        agent = Agent(proc)
        self.children.append(agent)
        entry["pid"] = proc.pid
        hello = await agent.read(45)
        require(hello["node"] == name and hello["pid"] == proc.pid, "starter identity mismatch")
        entry.update(generation=hello["generation"], ready_us=micros() - self.begin)
        self.agents[name] = agent

    async def status(self):
        return dict(zip(self.agents, await together(a.command("status") for a in self.agents.values())))

    async def barrier(self, label):
        start = micros()
        enabled = self.mode == "active" and label != "disabled"
        while True:
            snapshot = await self.status()
            elapsed = micros() - start
            self.evidence["barriers"][label] = dict(snapshot=snapshot, wait_us=elapsed)
            require(elapsed <= 45_000_000, f"{label} convergence deadline exceeded")
            if converged(snapshot, self.agents, enabled):
                return
            await asyncio.sleep(0.1)

    async def window(self, name):
        plan = self.plan[name]
        window = dict(calls={caller: [] for caller in plan})
        self.evidence["windows"][name] = window
        before = await self.status()
        start = micros()

        async def run_caller(caller, ids):
            for request in ids:
                row = dict(issued=request, sent_us=micros() - self.begin)
                window["calls"][caller].append(row)
                response = await self.agents[caller].command("call", id=request)
                row.update(response, completed_us=micros() - self.begin)

        await together(run_caller(caller, ids) for caller, ids in plan.items())
        window["elapsed_us"] = micros() - start
        after = await self.status()
        # Sample before taking handler ledgers. Include concurrent node work.
        for key, samples in (("before", before), ("after", after)):
            window[key] = {node: row["attempts"] for node, row in samples.items()}
            window[key + "_sessions"] = {node: row["session"] for node, row in samples.items()}
        providers = {node: a for node, a in self.agents.items() if node not in plan}
        replies = await together(a.command("receipts") for a in providers.values())
        window["receipts"] = {node: reply["requests"] for node, reply in zip(providers, replies)}

    async def run(self):
        provision = await asyncio.create_subprocess_exec(
            self.binary, "provision", self.root, str(self.nodes))
        self.children.append(Agent(provision))
        require(await asyncio.wait_for(provision.wait(), 30) == 0, "fixture provisioning failed")
        self.begin = micros()
        # Serial starts isolate per-process readiness from burst admission.
        for slot in range(self.callers + 1):
            await self.start(slot)
        # Prove this provider can serve every caller before testing its drain.
        await self.window("first")
        for slot in range(self.callers + 1, self.nodes):
            await self.start(slot)
        await self.barrier("initial")
        await self.window("steady")
        victim = f"node-{self.callers}"
        await self.agents[victim].change("ready", False)
        await self.window("drained")
        await self.agents[victim].change("ready", True)
        if self.mode == "active":
            await together(a.change("gossip", False) for a in self.agents.values())
        await self.barrier("disabled")
        await self.window("gossip_off")
        if self.mode == "active":
            await together(a.change("gossip", True) for a in self.agents.values())
        # Healthy gossip must never substitute for the authoritative directory.
        await self.barrier("resumed")
        callers = [self.agents[node] for node in self.plan["first"]]
        await together(a.change("outage", True) for a in callers)
        await self.window("directory_off")
        self.evidence["restore_us"] = micros() - self.begin
        await together(a.change("outage", False) for a in callers)
        await self.window("restored")
        failed = self.agents.pop(victim)
        self.evidence["crash_us"] = micros() - self.begin
        require(await failed.kill() == -signal.SIGKILL, "expected an abrupt provider loss")
        self.evidence["killed"] = failed.process.pid
        await self.window("crashed")
        # Use a fresh process, signing leaf, data directory and lease generation
        # for the same node name. Force every caller through the successor.
        await self.start(self.nodes)
        await self.barrier("replaced")
        for slot in range(self.callers + 1, self.nodes):
            await self.agents[f"node-{slot}"].change("ready", False)
        await self.window("replacement")
        self.evidence["stopped"] = await together(a.stop() for a in self.agents.values())


async def run(args, report):
    # Convert termination into cancellation so active children are reaped.
    loop = asyncio.get_running_loop()
    task = asyncio.current_task()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, task.cancel)
    try:
        for mode in MODES:
            with tempfile.TemporaryDirectory(prefix=f"discovery-{mode}-", dir=args.output.parent) as root:
                evidence = report["trials"][mode] = {}
                trial = Trial(args.agent, root, mode, report["config"], evidence)
                baseline = child_cpu_us()
                try:
                    await trial.run()
                finally:
                    await together(a.kill() for a in trial.children)
                    evidence["reaped"] = all(a.process.returncode is not None for a in trial.children)
                    evidence["child_cpu_us"] = child_cpu_us() - baseline
        report["summary"] = verify(report)
    finally:
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.remove_signal_handler(sig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--agent", type=Path, default=ROOT / "target/debug/examples/discovery-agent")
    parser.add_argument("--output", type=Path, required=True, help="new evidence file outside the checkout")
    parser.add_argument("--nodes", type=int, default=3)
    parser.add_argument("--callers", type=int, default=1)
    parser.add_argument("--calls", type=int, default=12, help="requests per caller per load window")
    parser.add_argument("--seed", type=int, default=607)
    args = parser.parse_args()
    if not (3 <= args.nodes <= 32 and 1 <= args.callers <= args.nodes - 2 and 1 <= args.calls <= 1000):
        parser.error("use 3–32 nodes, at least one caller and two providers, and 1–1000 calls")
    args.agent, args.output = args.agent.resolve(), args.output.resolve()
    if args.output.is_relative_to(ROOT):
        parser.error("write evidence outside the checkout")
    digest = hashlib.sha256()
    with args.agent.open("rb") as binary:
        for chunk in iter(lambda: binary.read(1024 * 1024), b""):
            digest.update(chunk)
    report = dict(format=1, environment="local-loopback", machines=1, multi_machine_gate="open",
                  config=dict(nodes=args.nodes, callers=args.callers, calls=args.calls, seed=args.seed),
                  revision=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
                  dirty=bool(subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT)),
                  agent_sha256=digest.hexdigest(), trials={}, passed=False)
    with args.output.open("x") as artifact:
        try:
            asyncio.run(run(args, report))
            report["passed"] = True
        except BaseException as error:
            report["failure"] = type(error).__name__
            raise
        finally:
            json.dump(report, artifact, indent=2)
            artifact.write("\n")
    for mode, windows in report["summary"].items():
        print(mode, sum(row["verified"] for row in windows.values()), "verified RPCs,",
              windows["directory_off"]["refused"], "expected refusals, steady p99",
              windows["steady"]["latency_us"]["p99"], "us")
    print("Single-host qualification only. Multi-machine gate open.")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, asyncio.TimeoutError) as error:
        sys.exit(f"local discovery qualification failed ({type(error).__name__}) {error}")
