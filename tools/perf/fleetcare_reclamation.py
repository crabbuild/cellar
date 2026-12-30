#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Sustained manifest-pack and retained-disk assertions for the Quorum lab."""

import concurrent.futures
import json
import time

from fleetcare_populate import Api


# Read the physical pack footers, including obsolete copies. Archive verifier
# inventories have their own directory and do not count against live apply.
PACK_CENSUS = """
import json
import os
import sys
from pathlib import Path

group, = sys.argv[1:]
roots = [p for p in Path('/data/node').glob(f'**/groups/*/*/{group}/*/pages')
         if 'archive-verifier' not in p.parts]
if len(roots) != 1:
    raise RuntimeError(f'expected one live page store: {roots}')
pages = files = size = 0
for path in roots[0].glob('*.pack'):
    try:
        with path.open('rb') as file:
            size_on_disk = file.seek(0, os.SEEK_END)
            file.seek(-52, os.SEEK_END)
            footer = file.read()
    except FileNotFoundError:
        continue
    count = int.from_bytes(footer[8:12], 'big')
    if (footer[:8] != b'CLRCMS01' or not 1 <= count <= 96
            or int.from_bytes(footer[12:20], 'big') + 52 != size_on_disk):
        raise RuntimeError(f'invalid manifest pack footer: {path}')
    pages += count
    size += size_on_disk
    files += 1
if not pages:
    raise RuntimeError('empty live page store')
print(json.dumps(dict(pages=pages, files=files, bytes=size)))
"""


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def inventory(observed):
    return next(group for group in observed["groups"] if group["namespace"] == "inventory")


def run_reclamation(lab, state, run, nodes, container_name, record):
    """Churn a fixed set of real FleetCare cells past two page budgets."""
    limit = state.get("manifest_pages", 262_144)
    require(limit <= 4096, "use a fresh lab with --manifest-pages 512..4096")
    require(state["seeded"], "run up before the reclamation test")
    paths = [f"/api/{tenant}/inventory/{location}" for tenant in range(2) for location in range(2)]
    block = max(4, limit // (8 * len(paths)))
    windows = (2 * limit + block * len(paths) - 1) // (block * len(paths)) + 4
    report = {"run": run, "page_limit": limit, "windows": [], "recovery": None,
              "image": lab.docker("inspect", "--format", "{{.Image}}", container_name(nodes[0]))}
    started = time.monotonic()
    floor = {}
    receipts = {}
    clients = []

    def api(voters):
        client = Api([f"http://127.0.0.1:{state['port'] + node}" for node in voters],
                     state["app_token"], rate=20)
        clients.append(client)
        return client

    def observed(voters):
        result = {}
        for node in voters:
            status, view = lab.operations(state, node, "/observe")
            require(status == 200, f"voter {node}: observation returned {status}")
            result[node] = view
        return result

    def snapshot(voters, index):
        observations = observed(voters)
        physical = {}
        for node, view in observations.items():
            group = inventory(view)
            stats = json.loads(lab.docker(
                "exec", container_name(node), "python3", "-c", PACK_CENSUS, group["group"]))
            require(stats["pages"] < limit, f"voter {node}: page quota reached")
            physical[node] = {**stats, "applied": group["applied"]}
        report["windows"].append({"index": index, "voters": physical})
        record(report)
        print(f"Manifest census {index}: " +
              ", ".join(f"voter {node}: {stats['pages']} pages, {stats['bytes']} bytes"
                         for node, stats in physical.items()), flush=True)

    def read_word(client, path):
        current = client.request("GET", path)["state"]
        return current["on_hand"], current["version"]

    def writes(client, batch):
        def cell(item):
            number, path = item
            stock, version = floor[path]
            sampled = []
            for i in range(block):
                command_id = f"{run}-reclaim-{batch}-{number}-{i}"
                payload = {"qty": 1, "po": command_id}
                value = client.request("POST", path, {
                    "command_id": command_id, "action": "replenish", "payload": payload,
                    "expected_version": version})
                receipt = value["receipt"]
                stock += 1
                version += 1
                require(receipt["accepted"] and receipt["command_id"] == command_id
                        and receipt["version"] == version and receipt["result"]["on_hand"] == stock,
                        f"unexpected receipt for {command_id}")
                if batch == 0 or i in (0, block - 1):
                    sampled.append(receipt)
            return path, (stock, version), sampled

        with concurrent.futures.ThreadPoolExecutor(max_workers=len(paths)) as pool:
            for path, next_floor, sampled in pool.map(cell, enumerate(paths)):
                floor[path] = next_floor
                receipts[path].extend(sampled)

    def verify(client):
        for path in paths:
            require(read_word(client, path) == floor[path], f"stock or version regressed at {path}")
            for receipt in receipts[path]:
                command_id = receipt["command_id"]
                restored = client.request("GET", f"{path}/receipts/{command_id}")["receipt"]
                require(restored == receipt, f"receipt changed for {command_id}")

    client = api(nodes)
    floor.update((path, read_word(client, path)) for path in paths)
    receipts.update((path, []) for path in paths)
    snapshot(nodes, 0)
    for batch in range(windows):
        writes(client, batch)
        snapshot(nodes, batch + 1)
    for node in nodes:
        samples = [entry["voters"][node] for entry in report["windows"]]
        middle, tail = samples[-8:-4], samples[-4:]
        require(max(sample["pages"] for sample in samples) <= 3 * limit // 4,
                f"voter {node}: peak page usage lost steady-state headroom")
        require(max(sample["pages"] for sample in tail) <=
                max(sample["pages"] for sample in middle) + limit // 8,
                f"voter {node}: page count still growing")
        require(max(sample["bytes"] for sample in tail) <=
                3 * max(sample["bytes"] for sample in middle) // 2,
                f"voter {node}: page bytes still growing")

    before = observed(nodes)
    leaders = {inventory(view)["leader"] for view in before.values()}
    targets = [node for node, view in before.items() if {inventory(view)["member"]} == leaders]
    require(len(targets) == 1, "voters disagree on the inventory leader")
    killed, = targets
    container = container_name(killed)
    survivors = tuple(node for node in nodes if node != killed)
    original_policy = lab.docker("inspect", "--format", "{{.HostConfig.RestartPolicy.Name}}", container)
    lab.docker("update", "--restart=no", container)
    try:
        lab.docker("kill", "--signal=KILL", container)
        print(f"Killed Inventory leader on voter {killed}", flush=True)
        client = api(survivors)
        writes(client, windows)
        floor_index = max(inventory(view)["applied"] for view in observed(survivors).values())
    finally:
        lab.docker("update", f"--restart={original_policy}", container)
        if lab.docker("inspect", "--format", "{{.State.Running}}", container) != "true":
            lab.docker("start", container)
        lab.wait_voter(state, killed, ready=True)

    deadline = time.monotonic() + 120
    while True:
        recovered = observed((killed,))[killed]
        if inventory(recovered)["applied"] >= floor_index:
            break
        require(time.monotonic() < deadline, "retained voter did not catch up")
        time.sleep(1)
    require(recovered["process"] != before[killed]["process"], "voter did not acquire a fresh boot")
    client = api((killed,))
    verify(client)
    for path in paths:
        receipt = receipts[path][0]
        command_id = receipt["command_id"]
        replay = client.request("POST", path, {
            "command_id": command_id, "action": "replenish",
            "payload": {"qty": 1, "po": command_id},
            "expected_version": receipt["version"] - 1})
        require(replay["replay"] and replay["receipt"] == receipt,
                f"retained command did not replay exactly: {command_id}")
        require(read_word(client, path) == floor[path], f"receipt replay mutated {path}")
    writes(api(nodes), windows + 1)
    verify(client)
    snapshot(nodes, windows + 2)
    report["recovery"] = {"killed_leader_voter": killed, "catch_up_index": floor_index,
                          "writes": (windows + 2) * block * len(paths),
                          "verified_receipts": sum(map(len, receipts.values())),
                          "exact_replays": len(paths),
                          "verified_stock_and_versions": floor,
                          "http_retries": sum(client.retries for client in clients),
                          "elapsed_s": round(time.monotonic() - started, 3)}
    record(report)
    print(json.dumps(report["recovery"], indent=2), flush=True)
