<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Raft campaign tools

Check shared Raft groups under process, disk, leader and storage failures. Local checks cannot establish performance across independent hosts, zones or cloud S3.

[Multi-Raft design](../../docs/design/multi-raft/README.md) · [Performance tools](../perf/README.md) · [Recovery tests](../cellule-recovery-tests/README.md) · [Release gates](release/README.md)

```text
 your machine                        dedicated VM (Colima)
 ┌───────────────────────┐           ┌──────────────────────────────┐
 │ campaign tool         │  Docker   │ voters: capped CPU, memory,  │
 │ saves each operation, ├──────────►│         one disk each        │
 │ then checks the reply │           │ RustFS: a local S3 store     │
 └───────────┬───────────┘           └──────────────────────────────┘
             ▼
   new output directory: result, journal, logs
```

## Pick a tool

| Question | Tool | Runs as |
| --- | --- | --- |
| Can batching cut heartbeat PUTs by at least 90% over 996 services and four managed hosts? | [`discovery_scale.py --hybrid-rustfs --backend "$backend"`](discovery_scale.py) | Optimized loopback trials, fresh versioned bucket for availability only |
| What does storage handle during service joins, assignments, quorum writes and repair? | [`full_fleet.py --rate 1000 --production-archive --binary "$binary" --output "$out"`](full_fleet.py) | Local RustFS, 996 services. `--rejoin` suspends Foca before load. `--interrupt-repair` suspends during joint consensus, partitions another voter, restores quorum, throttles managed trust reads past expiry, restarts the controller and replays 140 commands. |
| What do independent callers cost? | Add [`--reader-domains 100 --interrupt-repair`](full_fleet.py) to the preceding command. | One process, independent caller credentials, catalogs and execution domains. Providers share a catalog. Hot calls target one boot. Uniform and recovery calls use names with 32 active and 32 waiting slots per reader. |
| Can a trusted reader reduce S3 traffic? | Repeat the independent caller run with [`--read-relay`](../../docs/design/multi-raft/service-read-relay.md). | Dedicated loopback mTLS and relay catalog. Count every relay and provider read. Reject direct fallback in measured steady state. |
| Can shared batches reduce uniform GET + HEAD counts and read bytes after saturation? | [`discovery_scale.py --hybrid-load --sustained-overload --backend "$backend"`](discovery_scale.py) | Verify carried versions. Each of [600 bursts](../../crates/cellule/tests/support/cell_group_discovery_overload.rs) over 60 seconds must refuse 32 excess hot dials while serving 32 hot and 64 rotating requests. Both modes must repair both RF3 groups. |
| Do 20 quorum receipts survive ten boot replacements in a minute and two RF3 repairs? | [`discovery_scale.py --hybrid-churn --backend "$backend"`](discovery_scale.py) | Active and suspended 1,000-owner loopback trials, versioned availability only |
| Does one behavior of a shared group hold against a real store? | [`cell_groups.py`](#run-the-fixed-case-sets) | One native test process |
| Does a managed daemon survive lost leaders and a store outage? | [`daemon.py`](#test-the-managed-daemon) | Three or four containers |
| Does a public primitive survive retries, lost leaders and moves? | [`primitive_runner.py`](#test-the-public-primitives) | Three to six containers |
| Does a group come back after every voter disk is gone? | [Disaster drills](#lose-every-voter-disk) | Containers in one or two VMs |
| Do child databases survive crashes in each language? | [`facet_process.py`, `facet_voters.py`](#test-child-databases) | Native processes or containers |
| Does a container port survive a new leader? | `primitive_port_probe.py` | [Port controller guide](primitive-port-controller.md) |
| Do Node, V8 and Python guests keep their state? | `primitive_runner.py` | [Guest storage guide](../../examples/primitive-guest-storage/README.md) |
| Do the protocol rules hold in every order of events? | [`check.py` and the models](#check-the-models) | Nothing to deploy |

Add `--help` to any tool for its complete list of options.

## Prepare the VM and the store

```sh
colima start cellule-multi-raft --cpu 8 --memory 24 --disk 100 --activate=false
backend=$HOME/cellule-campaigns/backend
python3 tools/multi-raft/local.py prepare --output "$backend"
python3 tools/multi-raft/local.py probe --output "$backend"
```

| `local.py` action | Effect |
| --- | --- |
| `preflight` | Checks the size of the VM and creates nothing |
| `prepare` | Starts RustFS on loopback, with generated credentials in a new private directory |
| `probe` | Checks the conditional writes that Cellule needs to decide ownership |
| `stop` | Stops RustFS and keeps its data and credentials |

`cell_groups.py`, `daemon.py` and the hybrid trials above take this directory as `--backend`.

## Build an image

Build from a commit, so that the image holds exactly what Git has:

```sh
revision=$(git rev-parse HEAD)
git archive "$revision" | docker --context colima-cellule-multi-raft build \
  --build-arg SOURCE_REVISION="$revision" \
  --build-arg TARGET_CACHE_ID=cellule-my-checkout-daemon \
  -f tools/multi-raft/daemon.Dockerfile -t cellule-raft-daemon:my-checkout -
image=$(docker --context colima-cellule-multi-raft image inspect \
  cellule-raft-daemon:my-checkout --format '{{.Id}}')
```

| Recipe | Used by | Arguments of its own |
| --- | --- | --- |
| [`daemon.Dockerfile`](daemon.Dockerfile) | `daemon.py` | `TARGET_CACHE_ID` |
| [`Dockerfile`](Dockerfile) | Disaster drills, and the [disaster campaign](../perf/cell_groups.md#run-the-disaster-campaign) | `TARGET_CACHE_ID`. `CARGO_PROFILE` is `dev` for a drill and `lab` for the campaign. |
| [`primitive.Dockerfile`](primitive.Dockerfile) | `primitive_runner.py` and the probes | `--target` selects a guest runtime or a port fixture. `QUALIFICATION_SQL_REPLY_LOSS=1` adds a lost-reply fault. |
| [`facets.Dockerfile`](facets.Dockerfile) | `facet_voters.py --voter-image` | None |
| [`primitive-port-controller.Dockerfile`](primitive-port-controller.Dockerfile) | The [port controller](primitive-port-controller.md), built alone | None |

`BUILD_JOBS` limits the compiler jobs of every recipe. Raise it only when the VM has
memory to spare.

## Run the fixed case sets

`cell_groups.py` builds one test target and runs a fixed list of cases. Each case
starts three voters inside one native process.

```sh
python3 tools/multi-raft/cell_groups.py --suite archive \
  --backend "$backend" --output "$HOME/cellule-campaigns/archive-1"
```

| Suites | What they check |
| --- | --- |
| `archive*`, `sealed-sources`, `effects` | What reaches the store, and when a write may claim S3 durability |
| `routing-*` | Owner lookup, stale routes and reads after a move |
| `ordinary-*`, `binding-*`, `queue-*`, `workflow-*`, `shared-*` | The public SDK inside a shared group |
| `javascript-*`, `python-*` | The same through the language adapters |
| `native-docker*`, `controller-provider`, `provider-journals` | Containers that belong to cells in a group |
| `managed-foca-recovery` | Rotate a live voter certificate, inspect peers, resume two original voters under a hold and verify repair against RustFS |
| `foca-availability` | Verify named RPC, heartbeat expiry, lost replies and delayed writes after cutover and rollback on versioned RustFS |
| `foca-fleet` | Rotate ordinary Fleet listeners, fall back to targeted reads and replace a crashed writer at the same address on versioned RustFS |
| `managed-foca-disaster` | Restore stable histories under an existing evacuation and verify fence receipts from a cold process against RustFS |
| `managed-*` | Placement, split, merge, repair and retirement in a managed fleet |
| `cg13-recovery`, `managed-disaster-*`, `filesystem-disaster`, `cg15-reclaim` | Recovery after every voter is lost, and reclamation of old objects |

`record.json` says `PASSED` only when every case in the set ran and passed, and no
source changed meanwhile. Its `limitations` field says what the set does not prove.

Run the [discovery checks](discovery_scale.py) from the repository root.
Both discovery runners [check 36 service windows](named_service_evidence.py) across two callers, active and targeted modes, and one, four then three providers. Counts cover foreground client reads only.

```sh
python3 tools/multi-raft/discovery_scale.py
promtool test rules tools/multi-raft/discovery.rules.test.yml
```

- Placement and single-host loss across 8,192 groups, plus batch scheduling
  for 24,576 voter slots. A split rechecks two groups on local and remote
  voters. Removal latency still needs measurement on a live fleet.
- Seed selection and generation replacement over 1,000, 10,000 and 50,000
  identities. These are local index tests, without sockets or fleet admission.
- Race two provisioners, reconcile retries and test stale cancellation,
  first-boot engine conflicts and promotion into a live TLS discovery pair.
- Exercise registration, lost replies, revocation, lookup, shutdown and late
  heartbeats after expiry or replacement. Run two RF3 groups with 24 services.
  Require the failure detector to inspect only managed hosts.
- Verify the catalog pin and compute assignments for 50,000 proposed IDs.
  Run 16 live owners across three partitions. Reject an authenticated
  cross-partition announcement and verify cross-partition Raft repair.
- Deterministic loss and partition healing across 1,000 Foca instances,
  plus catalog TLS preflights, signed updates and cold reads with 1,000 signers.
- Direct replies on the caller's TLS connection, exact probe matching, relay
  routing and rejection of oversized, truncated or trailing response data.
- Two live RF3 groups with eight discovery owners. Rotate a voter certificate
  and force another owner's signed renewal between witness confirmation and
  exclusion. Require one admission attempt. Check that a trust floor change
  or hold still invalidates probe authority.
- Interrupt planning and each movement's evidence source, then require retries
  against the same reservations and check both groups after removal.
  Repeat with gossip suspended during both repairs, then rejoin the survivors.
- Repair with four active hosts, one observer and 995 unbooted enrollments.
  Check witnesses, budget refusal, rotation and S3 replay. Run writes with Foca active
  and suspended. Compare head and view reads, repair times and trust age at removal.
- Stable history recovery with an empty slot or an isolated evacuation.
  After two voter losses and verified isolation, retirement must restore
  the original operation. The fixture owns the disks and simulates platform
  authority.

Use `--reservations` for two in-memory trials without listeners. Stage 10,000
identities across 37 partitions, read every page cold, fill the managed roster
and check refusal preserves the reservation. Publish 10,000 service boots with
TLS preflight, read 40 partitions independently and verify each targeted lookup.

Run `python3 tools/multi-raft/discovery_scale.py --quorum-loopback` on an isolated
host or use the [manual workflow](../../.github/workflows/discovery-scale.yml).
After default checks, walk 8,192 histories cold on 1,000 nodes. Removing a
physical birth must invalidate inventory. Live trials run last to conserve ports.

The [named RPC control](../../crates/cellule/tests/support/raft_service_load.rs) compares exact and named connections with generated calls.
One caller shares readers over 120 operations per window with one, four, then three providers. Counts include background reads.

### Mixed fleets on loopback

Run 1,024 services alongside 16 managed owners. Journal one or all registrations. Verify exact-ID calls through same-address restart and RF3 repair.
With all registered, [test named calls](../../crates/cellule/tests/support/cell_group_discovery_named.rs) to every boot. Check process echoes, heartbeat renewal, retained reservations and an empty watch after withdrawal.
Time launch, convergence and withdrawals. Use `--loopback` for catalog stress and 2,049 listeners.

Use `--extended-loopback` on a dedicated host for 10,000 service listeners
and one managed owner across 80 partitions. It includes the catalog trials.
Add `--loopback` to include the smaller live trials too. Reserve at least
10,000 available loopback ports in 17000–31999 outside the ephemeral range
and allow headroom for simultaneous connections and open file descriptors.

Use the workflow profile below. Track startup failures, trust freshness,
inbound traffic and directed peer coverage separately.

```sh
CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
CARGO_PROFILE_TEST_OPT_LEVEL=1 CARGO_PROFILE_TEST_DEBUG_ASSERTIONS=true \
CARGO_PROFILE_TEST_OVERFLOW_CHECKS=true CARGO_INCREMENTAL=0 \
python3 tools/multi-raft/discovery_scale.py --extended-loopback
```

Both mixed discovery trials replace one remote service after convergence.
Change the certificate, process and addresses under the same reservation.
Check the new endpoint through a separate catalog client before starting
the successor. Require the original listener to stop and all observers
to converge again with the new publication epoch.

The loopback cases use independent signing keys, trust polls, mutual TLS and Foca timers.
Require a fresh, matching catalog revision and recent inbound traffic at
every observer. The in-memory store and local network share one machine.

- Three voters host two groups alongside one spare and 996 discovery-only
  participants on separate workers. Keep one-second leases. Verify full
  coverage before and after rotation. Stop
  a follower that leads the other group. Verify both RF3 memberships, four
  cells, both archives and discovery coverage after witnessed replacement.
- Recheck inventory, reject retired identities and fill the freed live slot.
  Require 1,025 lifetime registrations while limiting the roster to 1,024.
- All 1,000 discovery-only owners start from one verified roster and independently verify the new certificate binding.
  Rotate again after convergence with a 300 ms delay on the renewed owner's
  outbound receipts. Require supplemental requests, accepted replies and full coverage.

Repeat the two-group case in a fresh process after discovery-only testing. Both runs must pass.
Separately observe without scheduling hints, close all listeners before voter loss
and verify both repairs through targeted resolution. Require every survivor to
observe removal, resume with a signed successor in staggered order and converge.

All three [fallback trials](rejoin_evidence.py) verify writes, exact replay and linearizable reads while suspended, halfway through rejoin and after convergence. Check sampled p99 and last-listener times, failures and deferrals. The mixed run also requires named calls in each stage and 984 unchanged service boots, then withdrawal.

## Partitioned loopback and external storage

Repeat rotation, repair and targeted fallback across seven gossip partitions.
Check the raw observers against independently calculated partition rosters
and verify the public member pages and remote counts. Keep the original
single-partition all-peer checks.

`managed-foca-recovery` tests revocation, reissue and four-host issuer rotation
with a delayed standby in one and three gossip partitions against RustFS.
Allow five healthy minutes after review for two-voter rejoin with local images.

At 1,000 registrations both image modes replay acknowledged writes on the replacement voter with gossip active, suspended or interrupted during repair.
The interruption case checks blocked resume during evacuation, signed rejoin after removal and a new quorum write. Qualify convergence separately.

The `native-docker*` suites also need the Docker socket of the same VM, and an image
with BusyBox that the VM already holds:

```sh
docker --context colima-cellule-multi-raft pull busybox
export CELLULE_DOCKER_BACKEND_SOCKET="$HOME/.colima/cellule-multi-raft/docker.sock"
export CELLULE_DOCKER_BACKEND_IMAGE="$(docker --context colima-cellule-multi-raft \
  image inspect busybox --format '{{.Id}}')"
```

## Test the managed daemon

```sh
python3 tools/multi-raft/daemon.py --image "$image" \
  --backend "$backend" --output "$HOME/cellule-campaigns/daemon-1"
```

| Option | What the run covers |
| --- | --- |
| None | A killed leader, parking and waking, blocked archive writes, maintenance of a voter, a lost quorum |
| `--standby` | The same, with a fourth node that waits as a standby |
| `--repair` | Replace a failed voter from storage. Verify the observer's RustFS lease before loss and around live membership inspection. Check renewal and inspection logs if only the removal receipt appears |
| `--repair --foca` | Verify Foca rejoin, suspend all four listeners through fenced repair and SQL replay, then verify the new three-voter roster |
| `--primitives` | SQL and KV bindings in two groups, at both durability minimums |

Three voters need five CPUs and 11.5 GiB, and four need six CPUs and 14.5 GiB.
`record.json` holds the outcome. Each image mode has an operation journal.

## Test the public primitives

`primitive_runner.py` deploys a [real application](../../examples/primitive-coverage/README.md)
once for each case, injects one fault, and compares every reply with an independent
record of the faults. List the cases first. This starts nothing:

```sh
python3 tools/multi-raft/primitive_runner.py plan --entry sql-binding --scenario retry
```

A name such as `sql-binding-retry-mmq1` ends in four settings: `m`anaged or
`u`nmanaged, `m`aterialized or `e`xtents images, `q`uorum or `s`3 minimum, and one or
two cells in a group. Build the image, run the case, then collect the report:

```sh
revision=$(git rev-parse HEAD)
git archive "$revision" | docker --context colima-cellule-multi-raft build \
  --build-arg SOURCE_REVISION="$revision" \
  -f tools/multi-raft/primitive.Dockerfile -t cellule-primitives:my-checkout -
image=$(docker --context colima-cellule-multi-raft image inspect \
  cellule-primitives:my-checkout --format '{{.Id}}')
report=$HOME/cellule-campaigns/primitives
python3 tools/multi-raft/primitive_runner.py run --platform docker \
  --only sql-binding-retry-mmq1 --image "$image" \
  --colima-profile cellule-multi-raft --colima-home "$HOME/.colima" \
  --report "$report" --private "$HOME/cellule-campaigns/private"
python3 tools/multi-raft/primitive_runner.py assemble --report "$report"
```

- `attempts.json` lists every attempt. A repeated case gets a new directory, and the
  failed one stays.
- `assemble` says `acceptance` only when every planned case has a passing Docker run
  and the [primitive inventory](release/README.md) is reviewed. Otherwise the report is
  `diagnostic` or `failed`.
- `--probe` runs one narrow diagnostic with `--only`. It never counts toward the
  report.

To develop a case without Docker, use `--platform development`. The
[application guide](../../examples/primitive-coverage/README.md#run-it-without-docker)
shows the command.

For CellQueue, run `python3 tools/multi-raft/cell_queue_rustfs.py` with
`rustfs` on your path to test Fleet and Bucket separately from Raft. Each
[restart test](../../crates/cellule/tests/support/node_cell_queue.rs) uses a
fresh store and the ten-second Fleet node lease.

Fleet checks cold cell readiness with a read-only request before submitting the
enqueue once. After restart, both tests require automatic redelivery without a business request
and verify that the new owner and any witness renew their leases past the
first observed expiry.

List the Fleet and Bucket compatibility runs separately from Raft.

```sh
python3 tools/multi-raft/primitive_runner.py plan --entry cell-queue --namespace ordinary
```

Select one feature per Docker run with `--only` and the planned execution
names. The image's `QUEUE_FEATURE` build argument must match `native`,
`native-no-default` or `mixed`. Mixed also requires `QUALIFICATION_SQL_REPLY_LOSS=1`.

For the ordinary Python and JavaScript runs, build the `cell-queue-python`
or `cell-queue-javascript` target from the same source revision.

```sh
for language in python javascript; do
  git archive HEAD | docker build --target "cell-queue-$language" \
    --build-arg SOURCE_REVISION="$(git rev-parse HEAD)" \
    -f tools/multi-raft/primitive.Dockerfile -t "cellule-cell-queue:$language" -
done
```

The [Python](../../examples/primitive-guest-storage/cell_queue.py) and
[JavaScript](../../examples/primitive-guest-storage/cell_queue.mjs) handlers
use the SDK cell fetch binding. The Rust account owns the transactional
queue. The report stores each handler separately from its host executable.

The `due-work` driver parks an RF3 group after losing a leader. Managed
groups need a fleet reservation. Unmanaged groups require the exact applied
position and membership revision. The driver waits for completion signals
from the workers before querying the cell.

During Docker events activation, the runner checks all voters together and
restarts exited peers on retained disks within the original limits. If both peers have restarted, one exits again
and nobody is ready, the runner also restarts the unready original voter.
All three must pass command and public readiness before the test starts.

## Lose every voter disk

**These drills delete voter containers and disks for good.** They touch only what they
created, and check each ID and label first. Use a disposable VM.

| Tool | What it destroys and restores |
| --- | --- |
| [`group_disaster.py`](group_disaster.py) | One group with three cells. Add `--facets` for child databases. |
| [`managed_group_transition.py`](managed_group_transition.py) | A managed fleet that loses all five nodes during a split. With `--published`, after the split and with newer writes. |
| [`managed_group_drill.py`](managed_group_drill.py) | Nothing. It only checks the source side of a managed group. |

```sh
docker --context colima-cellule-multi-raft build -f tools/multi-raft/Dockerfile \
  --build-arg TARGET_CACHE_ID=cellule-my-checkout-drill \
  --build-arg SOURCE_REVISION="$(git rev-parse HEAD)" -t cellule-group:my-checkout .
image=$(docker --context colima-cellule-multi-raft image inspect \
  cellule-group:my-checkout --format '{{.Id}}')
python3 tools/multi-raft/group_disaster.py --context colima-cellule-multi-raft \
  --image "$image" --mode materialized --output "$HOME/cellule-campaigns/disaster-1"
```

Run it again with `--mode extents`. Trust a run only when `report.json` has both
`completed` and `shutdown_verified`. You need OpenSSL 3 first on your `PATH`, because
the drill signs a permanent fence for the old voters.

`managed_group_transition.py` needs a second VM for the new voters, with the same image
loaded. Name both profiles `cellule-multi-raft-<name>` and leave them empty. **It stops,
resizes and restarts both VMs**, to at most 8 CPUs and 24 GiB, and leaves them at the
new size.

## Test child databases

[Facets](../../docs/design/multi-raft/primitives.md) are child databases that commit
with their parent. Both drills use loopback, need `rustfs` on your `PATH`, and delete
their own data.

```sh
cargo build --locked -p cellule --bin cellule-perf-cell-group
python3 tools/multi-raft/facet_process.py --scratch "$HOME/cellule-campaigns"
python3 tools/multi-raft/facet_voters.py --scratch "$HOME/cellule-campaigns" \
  --parent rust --backend node --rounds 2 --parallel 2
```

`facet_process.py` kills native voters. `facet_voters.py` mixes Rust, Python and
JavaScript parents and children, so it needs the toolchains of both
[language](../../crates/cellule-python/README.md)
[adapters](../../crates/cellule-javascript/README.md). With `--voter-image`, every voter
runs in a container instead.

## Check the models

```sh
python3 tools/multi-raft/models/scale_in_model.py
python3 tools/multi-raft/models/scale_in_failures.py
python3 tools/multi-raft/models/incident.py
python3 tools/multi-raft/tla/check.py /path/to/tla2tools.jar
```

The Python models explore node retirement and [overlapping failures](models/incident.py).
The incident model checks a proposed takeover of the disruption slot, including
lost platform replies, joint membership and two recovery batches. It assumes
evidence can eventually be obtained.

The last command needs Java
and the TLA+ tools. It checks every model, then breaks one rule at a time and requires
TLC to find the fault.

| Model | Rule |
| --- | --- |
| [`CellGroupDurability`](tla/CellGroupDurability.tla) | An acknowledgment has the proof that it names |
| [`CellGroupTransfer`](tla/CellGroupTransfer.tla) | A split or merge never leaves two writers for a cell |
| [`CellGroupRecovery`](tla/CellGroupRecovery.tla) | Recovery fences the old history before it publishes a new one |
| [`ReadAuthority`](tla/ReadAuthority.tla) | A linearizable read has current authority |
| [`ArchiveCollection`](tla/ArchiveCollection.tla) | Cleanup never deletes an object that something can still reach |
| [`BindingReservation`](tla/BindingReservation.tla), [`InvocationSettlement`](tla/InvocationSettlement.tla) | A call between cells takes effect at most once |

## Rules for every campaign

| Rule | Reason |
| --- | --- |
| Name an image by its `sha256:` ID | A tag can move between two runs |
| Commit your changes, then build | Each image embeds digests of its sources. The tools compare them with your checkout. |
| Use a VM named `cellule-multi-raft` or `cellule-multi-raft-<name>`, and nothing else in it | Other work changes timing, and the tools refuse other names |
| Use a new output directory for each run | A failed run is evidence too. Never edit or reuse it. |
| Never count a `development` or `--probe` run as evidence | Nothing limits a native process to the resources of a node |
| Keep `--private`, `config/`, `rustfs.env` and signing keys to yourself | They hold generated credentials, and a key can sign fences |

Keep the names of the Colima home and the profile short. The path of the Docker socket
must stay under 104 characters.

## Clean up

Campaigns stop what they started and keep the disks for inspection. Use a label with
the [clean-up commands](../perf/README.md#clean-up):

| Tool | Label | Also remove |
| --- | --- | --- |
| `local.py` | `cellule.multi-raft.run=<owner>`, from `environment.json` | The backend directory |
| `daemon.py` | `io.cellule.daemon.run=<run>` and `io.cellule.daemon.artifact=<run>` | `/tmp/cellule-daemon-<run>` in the VM |
| Disaster drills | `io.cellule.dr.run=<run id>` | Nothing |
| `primitive_runner.py` and the probes | None left. They remove their containers. | Volumes that start with `cprim-`, and `~/cellule-primitive` in the VM |

The other Python files here are modules of these tools. The
[unit tests](test_cell_groups.py) beside them need no VM:

```sh
python3 -B -m unittest discover -s tools/multi-raft -p 'test_*.py'
```
