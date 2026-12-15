<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Managed multi-Raft deployment harness

`raft_fleet.py` provisions three to six fresh native containers and RustFS on
a dedicated `colima-cellar-raft-perf` or `colima-cellar-si<hex>` context. Each node has 1 CPU, 3 GiB memory,
swap disabled and automatic restart disabled. All nodes report the **same physical
host**, and the fleet explicitly uses node separation. This is a container
failure lab, not independent-host availability qualification.

## Scale-out and scale-in

A policy can stage one empty node for scale-out. With `nodes` set to `6`, the
sixth node is staged implicitly. Set `"initial_active": 4` with `"nodes": 5`
to seed four nodes and stage the fifth (4+1), or `"initial_active": 5` with
`"nodes": 6` to state the six-node default. No other combination is accepted.
The seed, `scale-out`, `scale-in` and `online-scale-in` commands below act on
the staged node, whichever profile it belongs to. A staged profile uses the
topology controller, so `StartRecovery` is refused there as in the six-node lab.

### Four active nodes and one staged node

[`raft_fleet_four_plus_one.json`](raft_fleet_four_plus_one.json) is a starting
policy for 1,000 counter cells in 100 groups of ten. Replace its
`incarnation`, `physical_host` and `owner` for each run. The seed places all
four three-node voter sets, giving every node 75 groups: 250 leader cells and
750 served cells. Losing one of the four nodes leaves every survivor with all
100 groups. `group_capacity` is 112 to hold those 100 groups plus movement
headroom. After `scale-out` activates node five, each node serves 600 cells.

Each lab image charge reserves eight times the 1-MiB image quota, so every
cell copy reserves 8 MiB. The policy therefore needs about 22.4 GiB of backing
per node and about 128 GiB for the fleet with RustFS. The ten-, five- and
25-cell group layouts need the same disk, because the reservation scales with
cells. Provisioning also needs seven VM CPUs and 19 GiB of VM memory. These are
configuration bounds, not measured capacity or a performance recommendation.

With `nodes` set to `6`, provisioning stages an empty sixth node. `admit` and
`seed` activate and distribute the initial groups over nodes 1 through 5. The
sixth node retains its Registered boot until the scale-out command qualifies
and activates it. The lab installs explicit read and write ingress permissions
for its authenticated Active boots before seeding or moving replicas. The
topology controller runs on node 1.

In five- and six-node profiles, each node runs guarded removed-member cleanup. Node 1
collects its local replicas through the topology worker. The other nodes run
their own cleanup workers. A completed move queues cleanup on its original
source. The placement planner still charges the old binding until physical
cleanup and its catalog receipt settle. This allows scale-in to use the fourth
kept node as a recovery target again while preserving RF3.

```sh
python3 tools/perf/raft_fleet_operations.py admit --run /absolute/path/run
python3 tools/perf/raft_fleet_operations.py seed --run /absolute/path/run
python3 tools/perf/raft_fleet_operations.py scale-out --run /absolute/path/run \
  --interrupt-controller
python3 tools/perf/raft_fleet_operations.py scale-in --run /absolute/path/run \
  --keep 1 2 3 4
```

Use `--interrupt-controller` for the restart qualification. This case requires
an active operation with a committed movement permit at the interruption and
resumes that same operation. The ordinary `scale-out` command leaves the worker
running while it redistributes the groups. `scale-in` accepts four or five
explicit keep nodes and requires node 1 to remain. Retry using the same command
and options to reconcile the retained intent after an unknown reply.

Completion requires the matching rooted placement receipt and three fresh RF3
inventory windows. Each window checks that the live voter copies are balanced
within the keep set and uses a foreground linearizable read to prove that each
kept node serves a group on the observed Active boot. The runner retains the
group memberships, boot identities and reads with the operation ID. If cleanup
changes the catalog revision mid-observation, the runner discards that sample
and starts a new three-window verification under the same operation. Departing
processes and their storage remain available for the
[guarded removal workflow](../../docs/design/multi-raft/fleet-operations/operator-workflows.md#evacuate-and-permanently-remove-a-node).

### Exercise online scale-in through shutdown

Use a fresh isolated five-node Counter deployment with at least four groups
and spare capacity for movement and repair. For a separate Colima profile,
append four to eight lowercase hexadecimal digits to `cellar-si`. Use its
`COLIMA_HOME` throughout the run. Pass the matching `--context` and explicit
`--backing-disk` to provision. The runner checks the SSH and Docker Engine
identities before allocating storage. Keep all containers protected from
outside lifecycle actions. Only the driver may send traffic in this profile.

```sh
python3 tools/perf/raft_fleet_operations.py admit --run "$RUN"
python3 tools/perf/raft_fleet_operations.py seed --run "$RUN"
python3 tools/perf/raft_fleet_operations.py online-scale-in --run "$RUN" --keep 1 2 3 4
```

This last command consents to stopping the original boots outside the keep
set. Run it once in place of the placement-only `scale-in` command. On six
nodes, first complete scale-out. A second invocation with identical arguments
resumes the saved parent. The command establishes a baseline on every cell,
then runs a single independent foreground writer through surviving ingress
while management calls and exit checks are in flight. The writer rotates
through the keep set, follows each Quorum increment with a linearizable
read and waits 100 ms between pairs. Each command has a durable intent
and a bounded retry horizon. An unresolved expired command blocks this run.
After joining the writer, the runner verifies three placement windows and
writes once more on each cell. It replays each final unexpired command
through another ingress and checks the original result and commit index.
Every saved write token must work as a minimum read version on a survivor.
Finally the runner checks every replica against the expected counter value,
logical version, cell identity and group history. Budget time for one
additional read per recorded write inside the 15-minute run deadline.

For a separate departing-leader trial, choose the keep set so an original
leader leaves. On a fresh five-node deployment where node 4 leads a group,
use the following command in place of the final command above.

```sh
python3 tools/perf/raft_fleet_operations.py online-scale-in --run "$RUN" --keep 1 2 3 5 --require-departing-leader
```

The driver requires a ready original leader before any writes and checks
again after warm-up. A retained voter samples the old and new terms while
the writer continues. The departing leader must report the eventual
replacement as a learner in its original term before losing leadership.
The first observed successor must be a retained original voter. Its own
ready-leader sample in the new term must still show the original voters
and the same learner. An election after promotion cannot pass this check.
The report requires completed pairs on that group before and after the
observed change during reconciliation. It verifies the successor against
the final quorum membership, including replacement member IDs. The
observation interval and surrounding traffic gap are sampling bounds.
Neither measures exact election downtime. The management report counts
typed waits separately from consecutive failed RPCs. Its milestones are
receipt times observed by the driver.

Retain the run directory privately. The completion report includes the
catalog receipts, observed successful exits, stable voter windows, management
failures and final counter reads pinned to all three voters of each cell.
The report includes maximum observed foreground latency, per-cell probe counts
and the number of read and write calls overlapping management requests on
the same monotonic clock. The continuity check fails on any foreground retry,
an interrupted or repeated run, missing cell or ingress coverage, or no
overlapping reads or writes. Recovery of an interrupted run can still
verify safe completion. Retain the ingress logs for unresolved calls.
The runner retains exited containers and data volumes, and never
issues a forced stop. A successful run demonstrates functional reconciliation
under intermittent foreground probes. It cannot establish continuous
availability, a latency bound, independent host failure tolerance or EC2
termination safety.

### Measure the scale-out

Provision a fresh six-node run with `--workload-profile /absolute/path/profile.json`
to select the reference application and pin Quorum or S3 acknowledgements.
Use the same population and group occupancy in the profile and fleet policy.
Set the profile topology to six nodes, three voters and one physical failure
domain for this lab.
After `admit` and `seed`, invoke the measured driver in place of `scale-out`.

```sh
python3 tools/perf/raft_fleet_load.py --run /absolute/path/run \
  --transition-seconds 600 --interrupt-controller --stage-metrics
```

The driver runs the open-loop workload before, during and after activation and
movement. It retains each scheduled arrival and outcome, on-time reads and
writes per second, scheduled-arrival p99 by operation, and the fraction of all
offered requests that miss their deadline. Each steady p99 requires at least
1,000 successful operations. The driver reconciles the reference history and
compares each cell with all three of its current voters after the run. The
load generator verifies the serving leader to resolve a route and reuses
that hint for up to five seconds in the same ingress cohort. The serving node
still authorizes each request. The generator checks successful replies against
the frozen cell and group history. A refusal or transport failure evicts the
hint for later requests. An ambiguous command stays quarantined with its
original identity. Node six becomes a candidate during scale-out once it
serves a group. Run Quorum and S3 in separate deployments.

The operation ledger syncs up to 32 pending records together and starts
immediately when idle. An invocation must be durable before dispatch, and a cell
stays reserved until its completion is durable. The scheduled latency includes
journal work and the route lookup. The ledger records lookup and request
durations separately. The server caps a timed write at the supplied remaining
budget without changing its command identity or replay deadline.

`--stage-metrics` captures authenticated node snapshots immediately before and
after each steady window, outside timed arrivals. The load report includes
per-node histogram and counter deltas for SQL preparation, Raft persistence and
settlement, archive coverage, and other native stages. The raw snapshots remain
beside the report. A missing sample or changed process is recorded as a metrics
error. These stage timings overlap and can include background work. Movement
latency still comes from the workload ledger, including controller interruption.

Add `--scale-in-keep 1 2 3 4` to keep the same history and scheduled workload
through a subsequent six-to-four redistribution and verify all surviving copies.
The output is one fixed-rate sample. Capacity qualification requires the
independent-host, rate-sweep, repeat and fault gates in the
[scale-out implementation plan](../../docs/design/multi-raft/fleet-operations/implementation-plan.md#first-deployed-milestone--automatic-five-to-six-scale-out).

`raft.py` and `raft_run.py` use static placement. The reference runner verifies
linearizable traffic against the assigned voters and addresses each voter
explicitly in the final replica scan. At-least traffic retains its assigned
follower check.

Setting `RAFT_FLEET_CONFIG=/config/fleet.json` selects managed enrollment in the
same binary. Managed startup refuses retained volumes; intact return must
follow the separate maintenance protocol. Do not restart a single-use container.
An empty filesystem mounted before startup is accepted; its existing directory
does not select resume mode. The native log still rejects any retained contents.

## Provisioning

Build the current checkout with `tools/perf/raft.Dockerfile`, then pass its
immutable image ID. The runner checks the complete source manifest and executable
digest. Provisioning needs at least `nodes + 2` VM CPUs and `nodes * 3 + 4` GiB
available to the Linux Engine. It refuses an existing managed deployment and
never deletes retained containers or volumes.

```sh
python3 tools/perf/raft_fleet.py provision \
  --image sha256:YOUR_BUILT_IMAGE_ID \
  --policy /absolute/path/fleet.json \
  --output /absolute/path/external-qualification/run-1 --cells 15
```

The bounded JSON policy is the `Config` type in
[config.rs](raft_fleet/config.rs). It contains unique nonzero 16-byte arrays
`incarnation` and `physical_host`, an alphanumeric/hyphen `owner`, `nodes`,
`group_capacity`, `image_bytes`, `extent_bytes`, `replay_extent_bytes`,
`durable_bytes`, `storage`, and the explicit
`FleetDockerResourcePolicy` under `resources`, including required `placement`
fields `revision`, `distinct_zones`, `distinct_regions` and `max_work`. These
constraints govern repair before a rooted topology policy exists; omission
refuses preflight. Rooted physical-host separation is checked independently.
Image reservations charge eight
copies per slot. Capacity must cover those reservations and durable overhead.
The node and replay extent inventories enforce their separate explicit byte
ceilings. Overhead covers the entire metadata, shared-log and replay filesystems,
the node extent inventory, extent cache, archive replay image work and bounded container logs.
Private image reservations are charged separately. The generic inventory and
snapshot scratch defaults are not used.
The resource policy is a trusted deployment bound, not a measurement. It must
account for shared logs, replay/extent inventories, temporary files, workers and
container data before capacity is qualified. Merely passing configuration
validation does not establish that the deployment can enforce those bounds.

`storage` supplies MiB-aligned byte ceilings for `metadata_bytes`, `raft_bytes`,
`images_bytes`, `replay_bytes`, `object_store_bytes`, `snapshot_scratch_bytes`,
and `extent_cache_bytes`. The node inventory must also admit the native private
workspace's WAL and capture reservations; image size alone is insufficient.
The runner provisions separate ext4 filesystems backed by exclusively created,
random-prewritten files on the dedicated VM data disk. It checks host free space
before allocation and keeps a 4-GiB reserve. It retains loop/backing-file/UUID
identities, verifies usable capacity, and never retries formatting or deletes
files after an unknown outcome. Direct-I/O prewrites avoid filling the guest
page cache. Ext4 uses one inode per 16 KiB and a journal of 1/64 of the backing
size (minimum 4 MiB); each filesystem must still expose at least 90% usable space.
Native roots are read-only, `/tmp` is a bounded
128-MiB tmpfs, and container logs are capped. RustFS data has a separate hard
filesystem bound, with bounded volatile logs and temporary files.

These loop-backed volumes are for a single VM boot. After a VM restart, their
recorded device mapping must be re-established and verified before any retained
volume maintenance; the harness does not perform that recovery automatically.
A filesystem ceiling bounds space but does not guarantee workload headroom or
availability after exhaustion. Capacity qualification and traffic testing remain
separate operations.

If the VM data disk's host volume lacks room, `--host-backing /absolute/directory`
places only the new filesystem backing files on another host volume. First mount
that owned directory writable at the same path in the dedicated Colima profile
using virtiofs. The runner verifies host-created identity bytes inside the guest
before allocating, checks free space on that volume, and also preserves the VM
metadata volume's 4-GiB reserve. It does not move or reformat existing VM data.
This adds a host shared-filesystem layer to disk I/O; retain that topology with
benchmark evidence and use the same backing mode for matched comparisons.

`--nodes-on-vm-root` keeps RustFS on the data disk and places the six nodes'
bounded ext4 volumes on the VM root disk. Use it on the dedicated lab VM when
the two disk images reside on separate host filesystems. The runner checks
distinct guest devices and free space on both host and guest filesystems, and
records their identities. Provisioning still prewrites every volume, verifies
its binding and UUID, and uses the same ext4 mount options. Size the VM root
disk for all node volumes plus the free-space reserve. Docker build storage
stays on the data disk.

For a five-node, 15-cell counter qualification, a conservative starting policy
uses 14 group slots, 4-MiB images, a 1-GiB node extent inventory and a 128-MiB
replay inventory. The following hard ceilings consume 19 GiB of backing across
the fleet; provisioning additionally requires 4 GiB of host free-space reserve.

| Pool | Per-node bound |
| --- | ---: |
| Metadata filesystem | 128 MiB |
| Shared Raft log and snapshot filesystem | 512 MiB |
| Cell images, inventory and cache filesystem | 2,048 MiB |
| Recovery replay filesystem | 384 MiB |
| Snapshot scratch within the Raft filesystem | 128 MiB |
| Extent cache within the images filesystem | 64 MiB |

RustFS gets a separate 4-GiB filesystem. The placement profile declares 2,752 MiB
of usable durable capacity and charges 2,176 MiB of non-group overhead. Each
resident group charges at least 32 MiB; a 64-MiB movement peak and 128-MiB reserve
leave room for 12 resident groups during single-node repair. Memory must still
be measured against the native buffer reservation and the actual cgroup usage.
These are configuration bounds for a small integration workload, not measured
500-cell capacity or a performance recommendation.

The 1-GiB extent inventory admits one private counter writer at a time under
the current 580-MiB main/WAL/capture reservation. The SQL owner releases an idle
writer when retaining it would prevent another equally bounded writer from
fitting. Active proposals retain their full reservation, and concurrent admission
can still return overload. Use measured workload concurrency when sizing a
throughput profile; group placement capacity is not a concurrent-writer count.

The initializer declares the extent-backed namespace and registers every node
with stable request IDs and revisions. Exact initializer retries reconcile the
original journal, even after later catalog writes; conflicting identity changes
fail. Nodes start sequentially, claim their real boots and discover authenticated
peers. Provisioning finishes only after every `/fleet` probe observes Registered
with no histories. The report records **capacity_qualified=false** and
**deployed_recovery_qualified=false**.

Evidence and process identities remain in the external run directory, whose
`config/` contains credentials. Do not commit or print its contents. Each
`container-N.json` records the exact immutable container and retained volume.
Configuration is copied into an owned Docker volume through a never-started
helper container, so external host workspace mounts are unnecessary. Native
containers mount that volume read-only. Docker failure details are retained in
the private run directory; command arguments containing credentials are not
printed.

## Operator requests

`GET /fleet` is authenticated and reports the current rooted state, native boot,
profile digest, group occupancy, installed trust revision and local recovery
diagnostics. It does not grant a health or removal proof.
Recovery diagnostics include each observed boot's health classification, direct
failure count, last inspection error and sample age. Use them to distinguish a
failed connection from stale metadata, local overload or an expired call.

`POST /fleet` accepts these explicit actions:

| Action | Inputs and boundary |
| --- | --- |
| `Capacity` | A full `FleetCapacityRequest` containing the original identity, revision and retained deployment attestation. `Qualify` admits Ready. `Activate` first binds the exact container, checks fresh Engine memory/limits and native occupancy, then invokes normal capacity admission. |
| `Reserve` | `request`, `history`, `voters` (three initial node numbers). Reserves the managed birth and resolves the physical namespace birth. |
| `Confirm` | `request`, `history`. Recovers the original reservation, reconciles physical birth and confirms it in the fleet catalog. |
| `ActivateInitial` | `history`. Registers and activates an initial member through the guarded SDK path. Send to each initial voter. This grants no replacement-membership bypass. |
| `StartRecovery` | Starts the Node-owned recovery worker with Docker isolation/resource providers and physical extent archive replay. Requires Active local capacity and complete namespace inventory. Explicitly authorizes permanent failed-boot isolation. |

`history` contains an integer `cell`, plus nonzero 16-byte `group` and
`incarnation` arrays. The namespace and class come from the compiled deployment.
`request` is `FleetRequestIdentity`: `id`, `operation`, `principal` and
`expected_revision`. Keep these exact values after a timeout or lost response.

```sh
python3 tools/perf/raft_fleet.py apply --run /absolute/path/external-qualification/run-1 \
  --node 1 --command /absolute/path/operator-request.json
```

The client syncs an immutable request record before dispatch and retains each
response. Repeating the command reconciles the same identity and payload; it
never changes the expected revision or invents a new operation after failure.
Failed mutations remain unconfirmed. The endpoint has a 16-KiB request limit,
one mutation at a time per node and a 30-second outer deadline; each native
admission retains its existing five-second budget.
An activation retry at an older revision first uses native receipt reconciliation.
An exact committed request can succeed after its process or Engine has stopped;
an uncommitted or changed request cannot use this path to activate capacity.

Node shutdown stops and joins the recovery worker; durable operations, reservations
and excluded boots remain owned. This lab endpoint does not implement intact
return or an independent controller stop/restart command.

Qualify and activate all intended nodes before reserving births. Recovery should
start after bindings and initial RF3 groups are verified. Its status is local
diagnostics; independently verify committed membership, archive coverage and
foreground writes before claiming successful healing or terminal removal.
The managed endpoint refuses the static fixture's leadership-transfer shortcut.

The scenario runner collects actual kernel limits, native startup bounds,
mounted-filesystem capacity and retained loop/UUID bindings before admission:

```sh
python3 tools/perf/raft_fleet_operations.py admit --run /absolute/path/run-1
python3 tools/perf/raft_fleet_operations.py seed --run /absolute/path/run-1
```

`admit` qualifies and activates each empty Registered node. `seed` reserves and
confirms the configured cell histories, then activates their three initial
members. These actions retain exact request payloads before dispatch; rerunning
the same mode reconciles prior receipts. Unknown mutations stop the invocation
without refreshing their revisions or generating replacement requests.
Successful activation alone does not establish elected leaders, successful
foreground writes, archive catch-up or recovery.

## Remaining qualification

This harness exposes the deployment path; it is not a full scenario runner yet.
Measured capacity admission, RF3 writes during extent-backed recovery and
terminal removal, controller interruption, intact return, capacity changes,
multi-failure handling, 500-cell density and matched TPS/p99/soak runs remain
separate required checks. Do not infer any of them from a Registered fleet or
unit-test counts.
