<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# `rustfs_disaster` scenario drivers

Purpose: Define the six CG-13 scenario drivers, their Docker steps and the
campaign run that produces the `rustfs_disaster` profile evidence.

Status: design for CG-13, delivered in the increments listed under
[Delivery](#delivery). The profile, plan, verifier and exporter already exist in
[`cell_group_disaster.py`](../../../../tools/perf/cell_group_disaster.py). This
document covers only what produces the evidence they consume.

## Contract

The profile in [`profiles.json`](profiles.json) is fixed. Drivers never change
its targets, budgets or oracles:

- 256 cells, `Counter:c00000` through `Counter:c00255`, in four groups of 64.
- Five node slots and three voters per group (RF3).
- Three repetitions in each of the `materialized` and `extents` image modes:
  six cohorts.
- Each cohort runs six scenarios, every one on a fresh deployment, so a full
  campaign is 36 deployments. The scenarios are `{managed, unmanaged}` crossed
  with `{reclaimed, unpublished, published}`.
- Each scenario offers its frozen trace of 3,000 arrivals at 20 per second, a
  150-second measured window. 80% of the arrivals are S3-durable unit writes;
  the rest are linearizable reads.
- Group 0 splits at its middle cell in routing order, `Counter:c00154`, in
  the `unpublished` and `published` scenarios.

Each scenario directory holds `evidence.json` and `ledger.jsonl`, the shapes
that `verify_scenario` checks:

- **Ledger.** Every cell is enrolled at value 0 first. Then come one load
  window, the load invocations and their completions, and the restored-phase
  invocations after the first new voter launch. Every event has a
  one-based `order` and a non-decreasing `monotonic_ns`, both assigned under
  one lock.
- **Layout.** The source groups, and the split and its publication state.
- **Archive boundary.** For each fenced source: its acknowledged index,
  archived index and reclaimed index. A `reclaimed` scenario needs a reclaimed
  index of at least 1.
- **Authority witness.** The launch, inventory, fence, old-host restart probe
  and retained-restart events. For managed Docker deployments, the exported
  launcher journal ties those events to permanent source revocation, voter
  placement, and each voter's observed node and disk identities.
- **Restore.** The restored histories, the replica observations after
  restoration and after the retained restart, old-token probes, restored
  receipt callbacks and peer-seed bytes per new voter. For the managed counter,
  archive import starts the new history at sequence one with the restored value.
  Each later unit write advances the value and sequence together. The verifier
  checks those sequences in acknowledged and replica observations.
- **Resources and stops.** The cgroup memory peak and limit of every voter
  container, and a joined stop of every new voter.

The verifier recomputes every gate from those raw observations. A missing
observation refuses rather than counting as zero.

## Layout

Cell-group ranges partition cells by the SHA-256 of each cell's routing
preimage (`CellId::routing_preimage`), not by name. Every driver deploys the
frozen namespace ID `[2; 16]`, so routing order is fixed. The plan and verifier
list each group's cells in that order, as `raft_groups.Layout` does for the
occupancy campaigns.

Group `g` owns the `g`-th run of 64 cells in routing order. Its range runs from
the routing key of its first cell to the key of the next group's first cell.
The first and last groups are unbounded below and above. Its three voters
occupy node slots `g+1`, `g+2` and `g+3`, wrapping around after slot 5:

| Group | Routed cells | Slots |
| --- | --- | --- |
| 0 | 1–64 | 1, 2, 3 |
| 1 | 65–128 | 2, 3, 4 |
| 2 | 129–192 | 3, 4, 5 |
| 3 | 193–256 | 4, 5, 1 |

A split of group 0 at its 33rd routed cell, `Counter:c00154`, creates two
children of 32 cells each. Both keep slots 1, 2 and 3, with fresh member
identities. Each restored history keeps its source's slots on the new
generation's voters.

PR #224's plan grouped cells by name and split at `Counter:c00032`. No
directory can route that layout, because each group must be one contiguous
range of routing keys. The plan and verifier now derive both groups and pivot
from routing order. Gates, budgets, the counter oracle and the arrival trace
are unchanged.

## Deployment

Every scenario owns one Docker network on its planned `/24`, one RustFS
container on a fresh object volume, five old-generation voters and five
new-generation voters. Every container, volume and network carries the
scenario owner's label. The controller is the sole launcher
(`group_fence.Launcher` or `managed_group_fence.ManagedLauncher`). Its ledger
and Ed25519 signing key never enter a container.

**Unmanaged.** All containers run on one Docker engine. A fenced old voter's
disk is deleted before any new voter launches, which is the order that
`authority` checks. The `cellar-perf-cell-group` voter hosts every group whose
voter roster includes its slot.

**Managed.** The launcher derives each deployment's host identity by hashing
`docker-daemon/<ID>` from its bound Docker engine. The SDK refuses a replacement
on a fenced old host. The hash distinguishes local Engine instances and says
nothing about independent machines or failure domains. Replacement voters use
a second engine, as in the
[managed transition drill](../../../../tools/multi-raft/README.md#managed-transition-disaster-driver).
Both engines carry the exact same immutable source-built image. RustFS stays on
the source engine and the existing S3 relay serves the replacement network.
The driver reads the same Fleet catalog through both paths before it starts
any voter. After permanent launch revocation, it checks every old container
and disk is absent and every old-container restart refuses before it launches
a replacement voter.

In the [campaign configuration](../../../../tools/perf/cell_groups.md#private-configuration),
set `disaster_replacement` to an object with `context`, `engine_id` and
`rustfs_host`. Both contexts and Engine IDs must differ. `rustfs_host` is the
private IPv4 address through which the replacement VM reaches the source
RustFS loopback forward at `port_base`. On Colima this is the replacement
VM's concrete IPv4 address for `host.lima.internal` as seen by its relay.
Reserve `port_base` through `port_base + 10` for the source RustFS and both
voter generations. Read-only preflight checks both Engine IDs, limits, active
driver ownership, pool overlaps and the pinned build. It does not start,
stop, resize or reconfigure either VM.

## Scenario flow

1. **Provision.** Create the network and RustFS, then launch the five old
   voters through the launcher. Record a `launch` event for each.
2. **Enroll.** Create the four groups and enroll every cell with S3
   durability at value 0.
3. **Topology.** For `unpublished`, plan, prepare and authorize the seal of
   the group 0 split, then stop before sealing. The parent keeps serving and
   no child is installed. For `published`, publish the split before the load
   window. Then let it retire, so the parent's archive holds are released
   before the fence. A managed `published` split runs consented: the voters'
   transition service executes and retires it.
4. **Load.** Open the window, offer the frozen trace open-loop at the planned
   rate, drain every invocation, then close the window. It must stay open for
   at least the planned 150 seconds.
5. **Archive drain.** Wait until each source's archive coverage reaches its
   acknowledged index. For `reclaimed`, also wait until its Raft log is
   reclaimed past its genesis snapshot. Record the boundary. A managed driver
   records, as the archived index, the cut that the recovery's fence pins.
6. **Fence.** Record each old voter's memory peak. Revoke the old generation,
   delete every old container and disk, confirm their absence and sign the
   recovery request. Probe a restart of every old container; each probe must
   fail. A managed fence binds the SDK's challenge. Binding the first one
   revokes the whole old generation, so every old voter is erased once,
   before any new voter launches. A later recovery signs its own challenge
   over the same erased inventory.
7. **Restore.** Restore each fenced source onto the new generation:
   - **Unmanaged:** the static recovery for a stable group, and the bound
     sealed-split recovery for the `unpublished` parent.
   - **Managed:** the transition recovery for the `unpublished` parent, then
     one stable recovery of every other group. The split owns the topology
     until its recovery settles, and the Fleet admits one recovery at a time.
     A retired `published` split leaves its children as stable groups, so
     they restore with the others in one stable recovery.

   One recovery runs at a time. A managed recovery's replacements then
   restart on their retained disks before they serve.
8. **Restored phase.**
   - Observe every restored voter's cell values. Every acknowledged cell then
     replays one acknowledged load write under its original identity, and its
     last load token is presented to the new history.
   - Read the receipt-callback count of every new voter.
   - Then acknowledge one fresh S3 write on every cell.
9. **Retained restart.** Stop and restart every new voter on its retained disk
   with a new process identity. Observe the replicas again.
10. **Joined stop.** Record each new voter's memory peak, then stop it with
    the joined-shutdown checks.

The driver records an unexpected failure in `errors` and keeps the scenario
directory. The campaign keeps every failed cohort.

## Ledger protocol

The load generator schedules arrival `i` at `start + i / rate`. Each arrival
runs on a bounded worker pool. A saturated pool records `reject` for that
arrival instead of delaying it, so the offered rate cannot drift. Each write
uses a fresh client identity with sequence 1. Concurrent writes to one cell
therefore never create a sequence gap, and its identity names exactly one
command for the replay.

Outcomes:

| Observation | Outcome |
| --- | --- |
| Success reply | `acknowledged` |
| Definite SDK refusal (`NotSubmitted`) | `refused` |
| Lost reply, timeout or unknown SDK outcome | `ambiguous` |
| Anything else | `failed` |

Write acknowledgements report the counter value, cell version, durability,
serving group history and version token. A write acknowledged with any
durability other than S3 counts as an unexpected error.

## Campaign integration

`cell_group_campaign.preflight` delegates lifecycle profiles to
`cell_group_disaster.preflight`. It now performs the same checks as an
occupancy campaign before any resource exists:

- the plan and every driver;
- an engine bound to its context and ID;
- Linux CPU and memory limits, at least `vm_requirements(5)`;
- no other active run, and no network overlapping the planned pool;
- the committed source manifest;
- the image's embedded manifest, its `cellar-perf-cell-group` digest and its
  pinned compiler.

The record keeps `build`, `vm`, `replacement` and `source_manifest` for
`verify` and `export`. Each managed scenario retains the bound engines and
networks, the relay's catalog observations, every voter's owned container and
volume, and cgroup, backing storage and process measurements at boot.
The campaign verifier binds those measurements to the fence and retained
restarts and exports their digests with the topology. `run` creates
`cohort-NNN/scenario-NAME` for every planned scenario,
calls its driver and stops at the first failure. That failed cohort is kept and
the campaign stays incomplete.

## Node changes

- **Unmanaged voter.** `cellar-perf-cell-group` hosts one group on three fixed
  nodes today. It must:
  - host every group of its slot from a layout file;
  - run the split's directory steps;
  - accept a client identity per command;
  - report the serving group history and the archive, applied and reclaimed
    indexes;
  - count receipt callbacks;
  - report peer-seed bytes.
- **Unmanaged operator.** `seed`, `publish` and the recovery plan run per
  group. A new step prepares the bound sealed-split recovery
  (`prepare_transition_group_recovery`), which
  [unmanaged sealed-split recovery](unmanaged-sealed-split-recovery.md) left
  without a Docker step.
- **Managed voter.** A `cg13` capacity raises the fixture limits to eight
  group slots, for the four groups and a split, and to 256-cell recovery
  images. It enables checkpoints and the node-owned transition service. It
  also admits up to 32 concurrent application requests beside the serialized
  control lane, refusing the rest, and keeps command receipts retryable for
  two hours. Status reports the archive owner's published cut and the reclaimed
  index. A read can serve the local replica's own image for replica
  observations, and a failed command reports whether the SDK classified it
  as ambiguous. SDK bounds are unchanged. The stable recovery steps already
  exist in the operator.
- **Split execution.** `unpublished` needs only the directory steps through
  `authorize_transition_seal`. `published` needs the whole split in the voter
  processes, as the native
  [source-archives fixture](../../../../crates/cellar/tests/support/cell_group_source_archives.rs)
  runs it in one process: `seal_source`, `install_transfer_voter`,
  `observe_transfer_install_quorum`, `publish_transfer`, `retire_source` and
  `release_retired_parent_holds`.

## Reclaimed index

An unmanaged voter reads the public `ReplicaLog::cell_group(history)`. Its Raft
`Storage::first_index` is one past the last compacted entry, so the voter
reports `first_index - 1`. A managed voter cannot reach the replica log, so
`CellGroupStatus` gains `reclaimed: Option<LogIndex>`, the index of the local
snapshot. It is `None` for a status decoded from a peer, because the wire
does not carry it. Both values are local observations. They grant no
authority and prove no archive coverage. Both voters enable checkpoints, so
their logs compact.

## Open decisions

- **Managed Docker trial.** Run a reduced trial in each image mode with both
  engines and the private RustFS relay. Check the Engine reports, old-writer
  erasure and retained boot observations before committing the full lab
  window. Host-free tests cover the setup and verifier. The Docker trial
  remains pending.
- **Run capacity.** The campaign keeps both Engines up. A shared host needs
  room for both preflight budgets. A staged VM handoff would need separate
  qualification.

## Restore rounds

The directory holds one recovery lock, and a recovery completes only when its
replacement quorum activates. Unmanaged restores therefore run in rounds, one
per fenced source:

1. Plan the recovery from the source's archive hold, captured from a live old
   voter before the fence.
2. Sign the certificate and enter the fence.
3. Stop every running replacement voter, then seed the source onto each of its
   three slots' disks. The first seed on a disk creates its log; later seeds
   resume it.
4. Publish, then restart every seeded slot with a new process identity, so
   each voter installs the same roster.
5. Activate on the replacement's leader, which completes the recovery, then
   bind its archive.

## Development platform

The voter binds each slot to its own ports. Development runs can therefore use
native voter processes and the native `rustfs` server on loopback, through the
same driver code and a process platform instead of Docker. Such runs check the
flow and the evidence shape only. They measure no cgroup memory and erase
directories rather than containers, so they are never campaign evidence.

Provenance makes that refusal mechanical:

- Every evidence record names its `platform`, and the ledger's first event
  declares the same platform.
- `verify_scenario`, which the campaign uses, accepts only `docker`.
- Campaign preflight refuses any driver that does not deploy on the Docker
  platform.
- `measure_development` runs the same oracle over a development run and marks
  its report development-only.

A managed development run also simulates the replacement host and declares
capacity budgets, following the managed fixture's pattern: distinct declared
host identities and `fixture-only/` attestation references. The SDK still
enforces the distinct-host rule for replacements.

## Resources

`vm_requirements(5)` asks for eight CPUs and 20 GiB: five voters at one CPU
and 3 GiB each, RustFS and a spare. Unmanaged scenarios use one such engine.
Managed scenarios use a replacement Engine with seven CPUs and 17 GiB for
five voters, the relay and the same spare reserve while the source RustFS
stays up. Running both fully sized VMs exceeds the shared 32-GiB development
Mac's capacity. A full campaign is 36 deployments. Each needs setup, 256
enrollments, the 150-second window, the drain, fence and restores, 512 replays
and probes, and a retained restart. The estimate is 6–9 hours, plus the managed
engine switches.

## Limits

Containers on one Docker host do not establish independent hosts, zones or
Amazon S3 behavior. Recovery time is not a service-level claim. The managed
replacement engine is a second VM on the same physical machine.

## Delivery

1. Campaign preflight and run loop for lifecycle profiles, with the shared
   ledger, load and evidence library. Tests run without Docker.
2. Multi-group unmanaged voter and operator steps, and the three unmanaged
   drivers, including the voters' cross-process execution of the published
   split through parent retirement. Delivered; each passes the verifier in a
   native development run.
3. Managed voter capacity and protocol, and the three managed drivers on the
   native development platform. Each passes the verifier's development measure
   in a native run. The same scenarios now have the paired Docker Engine
   adapter and placement verifier.
4. Reduced Docker trials in both image modes, then the full campaign, its
   verification and export, and the CG-13 evidence record.
