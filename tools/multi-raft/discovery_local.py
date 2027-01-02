#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Run paired ordinary Fleet trials on one host. Never closes the distributed gate."""

import argparse
import asyncio
import hashlib
import json
from pathlib import Path
import resource
import shutil
import signal
import subprocess
import sys
import tempfile
import time

import trial_clock
from discovery_relay import Relay
from discovery_store import local_store
from discovery_evidence import MODES, converged, require, schedule, verify


ROOT = Path(__file__).resolve().parents[2]


def micros():
    return time.monotonic_ns() // 1000


def child_cpu_us():
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return round(1_000_000 * (usage.ru_utime + usage.ru_stime))


async def observe_stderr(stream, entry):
    # Quiescence can complete even if sealing failed. Preserve the failure
    # signal independently of the typed shutdown report, never the raw log.
    entry.update(fences=0, failed_seals=0)
    async for line in stream:
        if b"SELF-FENCE:" in line:
            entry["fences"] += 1
        if b"node-log close: seal not durable" in line:
            entry["failed_seals"] += 1
        sys.stderr.buffer.write(line)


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
        return dict(pid=self.process.pid, exit=await asyncio.wait_for(self.process.wait(), 10),
                    report=reply)


class Trial:
    def __init__(self, binary, root, mode, config, evidence):
        self.binary, self.root, self.mode = binary, root, mode
        self.nodes, self.callers = config["nodes"], config["callers"]
        self.network = config.get("network", False)
        self.relay = None
        self.agents = {}
        self.children = []
        self.observers = []
        self.evidence = evidence
        self.burst = config.get("burst", 1)
        self.plan = schedule(config["seed"], self.callers, config["calls"], self.network, self.burst)
        evidence.update(starts=[], barriers={}, windows={}, stopped=[], schedule=self.plan)

    async def start(self, slot):
        name = f"node-{self.callers if slot == self.nodes else slot}"
        entry = dict(node=name, slot=slot, started_us=micros() - self.begin)
        self.evidence["starts"].append(entry)
        env = self.env
        if self.network and slot == self.callers:
            self.relay = Relay()
            env = dict(env, DISCOVERY_LOCAL_RELAY=await self.relay.start())
        proc = await asyncio.create_subprocess_exec(
            self.binary, self.mode, self.root, str(self.nodes), str(self.callers), str(slot),
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            limit=1024 * 1024, env=env)
        agent = Agent(proc)
        self.children.append(agent)
        self.observers.append(asyncio.create_task(observe_stderr(proc.stderr, entry)))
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
        if self.provider:
            with self.provider.lock:
                previous = self.provider.counts.copy()
        before = await self.status()
        start = micros()

        async def run_caller(caller, ids):
            if name == "burst":
                for start in range(0, len(ids), self.burst):
                    group = ids[start:start+self.burst]
                    rows = [dict(issued=item, sent_us=micros() - self.begin) for item in group]
                    window["calls"][caller].extend(rows)
                    replies = await self.agents[caller].command("burst", ids=group)
                    require(len(replies) == len(group), "missing burst response")
                    for row, reply in zip(rows, replies):
                        row.update(reply, completed_us=micros() - self.begin)
                return
            for request in ids:
                row = dict(issued=request, sent_us=micros() - self.begin)
                window["calls"][caller].append(row)
                response = await self.agents[caller].command("call", id=request)
                row.update(response, completed_us=micros() - self.begin)

        async def dispatch():
            await together(run_caller(caller, ids) for caller, ids in plan.items())

        if name == "stall":
            victim = self.agents[f"node-{self.callers}"].process
            victim.send_signal(signal.SIGSTOP)
            pending = asyncio.create_task(dispatch())
            try:
                await asyncio.sleep(0.2)
                window["resume_us"] = micros() - self.begin
            finally:
                victim.send_signal(signal.SIGCONT)
                await pending
        else:
            await dispatch()
        window["elapsed_us"] = micros() - start
        after = await self.status()
        if self.provider:
            with self.provider.lock:
                window["provider"] = dict(self.provider.counts - previous)
        # Sample before taking handler ledgers. Include concurrent node work.
        for key, samples in (("before", before), ("after", after)):
            window[key] = {node: row["attempts"] for node, row in samples.items()}
            window[key + "_sessions"] = {node: row["session"] for node, row in samples.items()}
        providers = {node: a for node, a in self.agents.items() if node not in plan}
        replies = await together(a.command("receipts") for a in providers.values())
        window["receipts"] = {node: reply["requests"] for node, reply in zip(providers, replies)}

    async def interrupt(self, victim):
        """Kill only after independent proof of handler entry. Restore alternatives first."""
        failed = self.agents[victim]
        caller = self.agents["node-0"]
        record = self.evidence["interruption"] = dict(issued="interrupt-after-entry")
        task = asyncio.create_task(caller.command("call", id=record["issued"]))
        try:
            async def wait_for_entry():
                while not task.done():
                    entries = (await failed.command("receipts"))["requests"]
                    if entries:
                        record["entries"] = entries
                        break
                    await asyncio.sleep(0.01)
                require(record.get("entries") == [record["issued"]], "no handler entry before crash")
                await self.alternatives(True)
                self.evidence["crash_us"] = micros() - self.begin
                require(await failed.kill() == -signal.SIGKILL, "expected an abrupt provider loss")
                self.evidence["killed"] = failed.process.pid
                del self.agents[victim]
            await asyncio.wait_for(wait_for_entry(), 4)
            record["response"] = await task
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        record["other_receipts"] = {}
        for name, agent in self.agents.items():
            if name not in self.plan["first"]:
                record["other_receipts"][name] = (await agent.command("receipts"))["requests"]

    async def alternatives(self, enabled):
        await together(self.agents[f"node-{i}"].change("ready", enabled)
                       for i in range(self.callers + 1, self.nodes))

    def resources(self):
        pids = ",".join(str(a.process.pid) for a in self.agents.values())
        rss = subprocess.check_output(["ps", "-o", "rss=", "-p", pids], text=True).split()
        require(len(rss) == len(self.agents), "missing participant resource sample")
        sample = dict(rss_kib=sum(map(int, rss)))
        if shutil.which("lsof"):
            lines = subprocess.check_output(["lsof", "-nP", "-a", "-p", pids,
                                             "-iTCP", "-Ff"], text=True, timeout=10)
            sample["tcp_descriptors"] = sum(line.startswith("f") for line in lines.splitlines())
        return sample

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
        self.evidence["steady_resources"] = await asyncio.to_thread(self.resources)
        victim = f"node-{self.callers}"
        if self.relay:
            for mode in ("delay", "drop", "heal"):
                await self.relay.phase(mode, self.mode == "active")
                await self.window(mode)
            await self.barrier("healed")
            self.evidence["relay"] = dict(self.relay.counts)
            self.relay.mode = "normal"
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
        await self.agents["node-0"].change("outage", True)
        if len(callers) > 1:
            await self.window("isolated")
        await together(a.change("outage", True) for a in callers)
        await self.window("directory_off")
        self.evidence["restore_us"] = micros() - self.begin
        await together(a.change("outage", False) for a in callers)
        await self.window("restored")
        await self.alternatives(False)
        await self.window("hot")
        if self.burst > 1:
            await self.window("burst")
        await self.window("stall")
        await self.interrupt(victim)
        await self.window("crashed")
        # Use a fresh process, signing leaf, data directory and lease generation
        # for the same node name. Force every caller through the successor.
        await self.start(self.nodes)
        await self.barrier("replaced")
        await self.alternatives(False)
        await self.window("replacement")
        self.evidence["shutdown"] = await together(a.stop() for a in self.agents.values())


async def run(args, report):
    # Convert termination into cancellation so active children are reaped.
    loop = asyncio.get_running_loop()
    task = asyncio.current_task()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, task.cancel)
    try:
        for mode in report["config"].get("order", MODES):
            with tempfile.TemporaryDirectory(prefix=f"discovery-{mode}-", dir=args.output.parent) as root:
                evidence = report["trials"][mode] = {}
                trial = Trial(args.agent, root, mode, report["config"], evidence)
                with local_store(root, evidence, report["config"].get("store") == "rustfs") as config:
                    trial.env, trial.provider = config
                    baseline = child_cpu_us()
                    try:
                        with trial_clock.observe() as evidence["clock"]:
                            await trial.run()
                    finally:
                        try:
                            await together(a.kill() for a in trial.children)
                            await together(trial.observers)
                        finally:
                            if trial.relay:
                                await trial.relay.close()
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
    parser.add_argument("--burst", type=int, default=1, help="repeat hot window with this many concurrent RPCs per caller")
    parser.add_argument("--seed", type=int, default=607)
    parser.add_argument("--network-faults", action="store_true", help="delay and drop inbound gossip at one provider")
    parser.add_argument("--rustfs", action="store_true", help="start a disposable versioned local store")
    parser.add_argument("--targeted-first", action="store_true", help="reverse the paired mode order")
    args = parser.parse_args()
    if not (3 <= args.nodes <= 32 and 1 <= args.callers <= args.nodes - 2 and 1 <= args.calls <= 1000):
        parser.error("use 3–32 nodes, at least one caller and two providers, and 1–1000 calls")
    if not (1 <= args.burst <= 16 and args.burst * args.callers <= 32 and args.calls % args.burst == 0):
        parser.error("burst must divide calls, allow 1–16 requests per caller and at most 32 total")
    args.agent, args.output = args.agent.resolve(), args.output.resolve()
    if args.output.is_relative_to(ROOT):
        parser.error("write evidence outside the checkout")
    digest = hashlib.sha256()
    with args.agent.open("rb") as binary:
        for chunk in iter(lambda: binary.read(1024 * 1024), b""):
            digest.update(chunk)
    report = dict(format=1, environment="local-loopback", machines=1, multi_machine_gate="open",
                  config=dict(nodes=args.nodes, callers=args.callers, calls=args.calls, seed=args.seed, burst=args.burst,
                              network=args.network_faults, store="rustfs" if args.rustfs else "sqlite",
                              order=list(reversed(MODES) if args.targeted_first else MODES)),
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
              sum(row["refused"] for row in windows.values()), "expected refusals, one unknown, steady p99",
              windows["steady"]["latency_us"]["p99"], "us")
    print("Single-host qualification only. Multi-machine gate open.")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, asyncio.TimeoutError) as error:
        sys.exit(f"local discovery qualification failed ({type(error).__name__}) {error}")
