<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# CG-17 primitive runner

Purpose: Define how CG-17 turns primitive coverage cells into exact test
executions against constrained voter processes, and how their evidence becomes
an acceptance report.

Status: design for CG17-01 and CG17-08, proposed on 2026-11-30. The per-cell
evidence library and `check-run` exist (#246). The runner supports plans,
the development platform and a SQL `retry` driver (#259), plus Docker
provisioning, the Docker event journal and report assembly (#271). The first
Docker SQL campaign is still due. See [Delivery](#delivery) and
[Development status](#development-status).

## Summary

On the cell-group Raft backend, the independent verifier admits a cell only from
its exact case command, run against at least three constrained voter processes.
The run's observations and ledger must reconcile every public symbol of the
cell's entry. The producer has the following components.

- **Executions.** An execution runs one exact case once, on one fresh deployment,
  and covers every cell in its plan. Those cells share the case and the
  deployment axes: backend, feature, image and namespace mode. They may differ in
  entry, minimum, occupancy and path. The default batch is one entry, minimum and
  occupancy across all of that entry's public paths. The plan has 5,984
  executions for 12,464 listed cells, including 2,240 guest executions.
- **Physical facts.** The runner creates every process slot a scenario needs
  before the test starts. It starts the initial voters, checks their effective
  limits and provisions the deployment. Every process identity therefore exists
  when the runner writes the plan, as `check-run` already requires.
- **Faults.** The driver causes faults itself, through a lab handle limited to the
  containers in its plan. The runner records Docker's own event stream for the
  execution, and refuses a run whose physical faults that stream does not show.
- **Platforms.** Contexts and observations name their platform. A development
  platform runs native processes for fast driver work, and acceptance refuses it.
- **Drivers.** Each case function orchestrates a scenario over family drivers.
  Without a plan, it only checks that its drivers cover every symbol of their
  entries.
- **First slice.** `sql-binding` under the `retry` scenario: 48 cells in 16
  executions, managed namespaces first.

## What the verifier requires

[`primitive_coverage.py`](../../../../tools/multi-raft/primitive_coverage.py)
expands the reviewed inventory into cells, each an entry, scenario and
configuration. The [runner contract](../../../../tools/multi-raft/README.md#runner-and-test-contract)
and the [acceptance evidence](qualification.md#machine-readable-inventory-and-acceptance-evidence)
define each cell's evidence. For each cell, a runner must provide:

- **The command.** The exact `[test, case, --exact, --test-threads=1, --nocapture]`
  exits 0, selects one test that passes, and prints a `cellar_primitive_evidence`
  marker that binds the cell's artifacts.
- **Processes.** Observations from the same source and binaries record the voter
  processes: at least three on the cell-group Raft backend. Each has its own disk
  and cgroup, at most one CPU and 3 GiB, and runs the reported voter executable.
- **Groups and faults.** The observations also record at least two groups of
  three observed voters, each holding exactly the cell's occupancy, and every
  fault of the cell's scenario in order.
- **The ledger.** It has a record for every symbol of the entry. Each record's
  observed outcome, result and state equal the expected ones, with no duplicate
  commit. Every commit carries the namespace minimum's proof.

The report binds each run to its executables by role (application, voter, CLI,
test) and feature mode. Several cells may cite one command, as long as that
command printed a marker for each of them.

## Components

| Component | Runs on | Owns |
| --- | --- | --- |
| Runner, `tools/multi-raft/primitive_runner.py` | The operator host | Plans, verified binaries, lab resources, contexts, the Docker event journal, retries and the report |
| Lab | A Linux Docker engine with cgroup v2: a dedicated Colima profile or a Linux CI host | Networks, RustFS containers and voter slots |
| Voter slot | One container | One disk, one cgroup and one process identity |
| Representative application | The voter executable | The public declarations under test: classes, bindings, handlers and routes |
| Test executable | The lab host, outside every container | The case function, with its drivers, faults, ledgers and markers |
| CLI | The lab host | Managed provisioning and the `cli` path |

In native feature modes, the application compiles into its own daemon, so the
application and voter roles name one executable. Python and JavaScript modes
separate them: there, the application is the package that the native voter
loads. Assembly pairs each passing context with the staged roles for its
feature and rechecks the executable and package digests. For cell storage,
the verifier checks the Node source package, V8 bundle and build inputs, or
CPython source and runtime inventory against the report's verified inputs.
The packaged single-group storage probes remain diagnostics.

The guest images copy the native CLI and test executable from the shared
build stage. Each runtime builds its own voter and package. Build stages
hold the shared target cache through source timestamp updates, Cargo and
artifact copying. The native stage streams build output and records the
test executable path for packaging.

The representative application is a new example, `examples/primitive-coverage/`.
It is an ordinary native daemon that uses the normal SDK registration, and it
grows with each family slice. The test executable is
`native_cell_groups_primitives`. The existing
[constrained daemon fixture](../../../../tools/multi-raft/README.md#constrained-linux-managed-daemon)
runs its own test executable as the voter. CG-17 keeps the application separate,
so the voter is built the way a user builds one.

## Executions

The cells of one execution share its case, its platform, and the deployment axes:
backend, feature, image and namespace mode. They may differ in entry, minimum,
occupancy and path. The deployment hosts two groups for each entry, minimum and
occupancy in the plan, and all of that entry's paths use those groups.

All cells of one execution pass or fail together, because they cite one libtest
result. Batching therefore trades isolation for fewer deployments. These
counts cover the original 4,872 cells:

| Cells batched into one execution | Executions | Largest execution |
| --- | ---: | ---: |
| One entry, minimum and occupancy, across its paths (default) | 2,016 | 5 cells |
| One entry, across its minima, occupancies and paths | 668 | 20 cells |
| Every entry of the case, for one minimum and occupancy | 316 | 56 cells |
| Every entry of the case, across all minima and occupancies | 88 | 224 cells |

The default stays per entry while families are delivered, so an unfinished
family cannot fail another family's cells. The [language hybrid](language-adapters.md#qualification)
adds one execution per cell. Planning includes both language features and
their SDK path. Running those plans requires feature-specific application and
driver packages with language evidence.

### Process slots

The plan names every process, so every slot that a scenario uses exists before
the test starts. The runner starts the initial voters. The driver starts the
others through the lab handle, which checks their effective limits the same way.
The Docker launcher measures a standby in its own container with the daemon
gated. The shell joins on SIGTERM after the launcher reads the effective
cgroup limits. The launcher arms the daemon after confirming a clean exit.
The standby keeps that container identity and disk for the driver's later
start. The runner rechecks measured limits before admitting capacity. Managed
first groups and unmanaged birth records name the three initial voters.

| Scenario | Slots | Initial voters |
| --- | --- | --- |
| `retry` | 3 voters | 3 |
| `leader` | 3 voters and 1 standby | 3 |
| `movement` | 4 voters | 3; the placement target starts empty |
| `archive` | 3 voters and 1 restore slot | 3 |
| `disaster` | 3 source voters and 3 fresh voters | The 3 source voters |
| `shutdown` | 3 voters | 3 |

Compatibility cells, which cover the Fleet and bucket backends and the other
feature modes, need their own slot plans. They follow once a family passes its
RF3 scenarios.

## Plan and contexts

For each execution, the runner writes this layout:

```text
report/
  binaries/native/{voter,cli,test}
  executions/<id>/plan.json
  executions/<id>/journal.jsonl
  executions/<id>/output.log
  executions/<id>/cells/<n>/context.json
  executions/<id>/cells/<n>/artifacts/
private/<id>/
```

The `application` role names the voter's artifact. The format-1 `plan.json`
names:

- the execution, platform, case and source revision;
- each role's binary digest;
- every process slot;
- the lab's network and RustFS container;
- the cells' context paths.

Each process entry is the observation record that `check-run` compares (`id`,
`disk`, `cgroup`, `cpu_millis`, `memory_bytes`, `voter_sha256`). It also carries
the slot's role and endpoints.

Each context keeps the fields from #246 and adds `platform`. Its
`artifact_prefix` is the cell's empty artifact directory, relative to the report
root. The test reads three variables:

| Variable | Value |
| --- | --- |
| `CELLAR_PRIMITIVE_PLAN` | The plan's absolute path. It replaces `CELLAR_PRIMITIVE_RUN`. |
| `CELLAR_PRIMITIVE_REPORT` | The report root. It replaces `CELLAR_PRIMITIVE_EVIDENCE_DIR`; each cell writes under its prefix. |
| `CELLAR_PRIMITIVE_SECRETS` | A private directory holding the application token, peer key and S3 credentials. It is never inside the report root. |

The runner runs the command from the report root, with the test's report-relative
artifact path as `argv[0]`. The recorded argv is therefore the executed argv. On a
Colima lab, the runner mirrors the execution directory into the guest, runs the
command there and copies the directory back, checking every digest.

Observations also gain `platform`. Acceptance and `check-run` require `docker`.
`check-run --development` applies every other check to a development run and
reports it as development-only. Both changes are hard cutovers at format 1.

For a replacement, each group in the observations carries three quorum
membership cuts on the original history. They record the initial voters,
membership on the joined voter after replacement, and membership on that
voter after a retained restart. Each cut includes the responding process,
term, barrier index and membership revision. The verifier compares the cuts
with the original RF3 process set and the recorded removed and joining
processes. The Docker journal must show the joining process start and then
exit and start again for the retained restart.

## Lab and deployment

### Docker platform

Before any resource exists, preflight checks:

- Linux with cgroup v2, and enough CPUs and memory for the requested lanes;
- that no other run's container carries the runner's label;
- that the image's revision label is the committed source and its embedded
  source manifest matches it, as [`daemon.py`](../../../../tools/multi-raft/daemon.py)
  does;
- the voter, CLI and test digests inside the image.

For each execution, the runner creates:

- **A network.** One bridge network on a planned `/24`, so lanes share no ports
  and partitions are real network events.
- **RustFS.** One RustFS container on a fresh volume, as each CG-13 scenario
  uses, so an outage affects only this execution.
- **Voter slots.** One container per slot, with the
  [daemon fixture's settings](../../../../crates/cellar/tests/support/raft_daemon_docker.rs):
  - one CPU, 3 GiB of memory and no swap;
  - no restart policy;
  - a read-only root and a private `/tmp`;
  - a non-root user and no capabilities;
  - one bind-mounted disk directory;
  - the execution's labels.

  The fixture uses the host network. The runner uses the execution's bridge
  instead.

The runner then starts the initial voters. It reads their effective limits from
`cpu.max`, `memory.max` and `memory.swap.max`, and their cgroup from
`/proc/<pid>/cgroup`. Then it provisions the deployment:

- **Managed.** The compiled CLI admits each node's capacity. It then creates two
  namespaces, each with one group, for every entry, minimum and occupancy in the
  plan.
- **Unmanaged.** The same layout goes into each slot's static configuration.

The driver creates each group's resource cells through ordinary SDK calls. It
verifies their occupancy by observation before any scenario step.

### Process identity

| Field | Docker platform |
| --- | --- |
| `id` | The container ID. A `docker start` of the same container keeps it. |
| `disk` | The slot's bind-mounted directory |
| `cgroup` | The container's cgroup v2 path |
| `cpu_millis` | `NanoCpus / 10^6`, which is 1,000 |
| `memory_bytes` | The memory limit, 3 GiB. The swap limit equals it. |
| `voter_sha256` | The voter executable's digest inside the image |

A retained restart starts the same container again, so the process keeps its
identity, disk and cgroup. A replacement or a fresh incarnation is a different
slot. The daemon fixture creates a new container for each restart; the
verifier's unique-disk rule rules that out here.

### Development platform

The same drivers run against native processes on the operator host, using
loopback ports, a local RustFS server and plain directories. Faults signal
processes, restart them on the same directory and stop RustFS.

Nothing enforces limits on this platform. A development process therefore
records `unconstrained:<pid>` as its cgroup, alongside the requested limits. Its
plan, contexts and observations say `development`, which acceptance refuses.
Development runs check the flow and the evidence shape only, as
[CG-13's development platform](rustfs-disaster-drivers.md#development-platform)
does.

## Addressing

The plan lists each slot's endpoints:

- the public listener, which serves both native and Axum routes;
- canonical command ingress;
- the authenticated observation endpoint;
- the peer endpoint.

It also lists the RustFS endpoint, bucket and prefix.

Credentials live only under `CELLAR_PRIMITIVE_SECRETS`. The runner redacts them
from captured output before storing it. Plans, contexts, artifacts and logs never
contain them.

The driver resolves group leadership through each slot's observation endpoint,
which reports each group's term, leader, applied and committed indexes, and cell
count. The plan maps a leader to its process identity. The fixture's
`POST /transfer/{namespace}` uses the observed term and the leader's current
membership revision. The driver observes the requested leader in a newer term
before it targets a process. It samples each group separately while the
groups have different memberships. A quorum membership read on the joined
voter confirms the final committed voter set and absence of joint members.

## Faults

The driver places each fault at the point its oracle needs. The runner
accepts numbered actions through the private control mailbox and checks the
slot and owned process identity. The SQL minority and replacement
diagnostics use a Docker lab handle that also checks the retained disk and
effective cgroup limits. Its Raft bridge can disconnect while a separate
storage bridge keeps the node's object-store lease reachable.

Both platforms handle `kill`, `stop` and `start` for voter slots. Docker also
handles `pause` and `resume` for process suspension, and `disconnect` and
`connect` using the execution's labelled bridge
and the slot's original IP address. Before acting it checks the container
identity and run, role and slot labels. A kill or joined stop returns the
measured exit code. A retained start waits for the rooted host to open its
ingress. It can confirm the boot before the group has quorum. A successful
first standby start returns the capacity attestation and operator endpoint
for the membership step.

Both platforms also handle `redeploy` on slot 0 of an `events` deployment.
It stops the three original voters with SIGTERM and requires each to exit 0,
selects the declared successor in each voter's deployment configuration, then
starts all three and waits for each to serve. No voter starts until all have
stopped, so the members never run mixed deployments. The reply carries the
stop, start and ready times. Docker checks each container's identity and
labels before it acts.

A suspension leaves the voter container and its disk in place. Resume can
thaw a process that then exits because its lease expired. A lost pause reply
keeps cleanup responsible for checking the owned container and thawing it
before the joined stop.

The Linux qualification image also builds a test-only realtime shim. It is
loaded explicitly into a selected process and samples an atomically replaced
voter-local file containing an offset in signed milliseconds. Only
`CLOCK_REALTIME` receives the offset. Other libc clocks continue normally so
operation deadlines, waits and measurement keep their original time base.
Unreadable or invalid offsets refuse the clock sample. An enabled voter
receives its own read-only offset directory. The runner accepts a numbered
`clock-offset` action only for an owned voter with this directory and
confirms the new offset by reading back its atomic replacement. A completed
write adds a runner offset record with the previous and current offsets for
the selected process. The independent checker requires a matching record
and voter samples that show the jump relative to monotonic elapsed time.

The clock scenario plans 64 executions and 192 cells for KV, Queue, Workflow
and alarms/cron. It selects the case 30 test and enables the wall-clock
controls in its voter deployment. The Queue driver observes persisted due
times and lease generations through the signed operator entrance. After a
leadership transfer to an earlier clock, the original due times must remain
unchanged. With no Queue traffic, three delayed messages must arrive once and
the held message must be redelivered under its original ID and the next lease
generation. The driver checks the retired SDK event before releasing the
successor's acknowledgement. The verifier binds the delivered IDs to their
ledger rows. Constrained Queue results and the Workflow and cron drivers
remain open.

The Queue `retry` driver also leases an SDK batch of two messages. The
callback records an acknowledgement and a retry, then the runner kills
the source group owner before the callback returns its decisions. The
successor must autonomously acquire both original messages under the
next lease generation after their stored expiry. The driver verifies
that exactly the retried member reaches the broker-owned DLQ under its
original ID, then restarts the original voter and reads the retained
source and DLQ state. The verifier ties both SDK ledger records to the
original members and checks the kill and retained start in the Docker
journal. The destination's independently committed reply-loss cut still
needs to be paired with this physical run.

| Fault | Action | Subjects | Journal check |
| --- | --- | --- | --- |
| `commit-reply-lost` | An in-process relay forwards the request, then closes the client connection at the first response byte. The commit is verified independently. | Operation identity | None |
| `same-id-reconciled` | Retry with the original identity. The original result returns, and the effect occurs once. | Operation identity | None |
| `leader-killed` | Move the cell's group leaders to one slot, then `kill` it | Process ID | `kill` with signal 9, then `die` with exit code 137 |
| `quorum-refused` | `disconnect` or `kill` a second voter. Minority writes and strong reads refuse. | The unavailable process IDs | `disconnect` or `die` of each |
| `follower-caught-up` | `connect` or `start` it again. Its applied index reaches the commit index. | Process ID | `connect` or `start` |
| `process-suspended`, `process-resumed` | `pause` then `resume` the owned voter while the test clock and deadline continue | The same process ID | `pause` then `unpause` |
| `voter-replaced` | Replace a member with the standby through the public membership API | Removed voter, then joining process | `start` of the joining process |
| `voter-replaced` | Replace a member with the standby through the public membership API | The removed voter and the standby | `start` of the observed container labelled `io.cellar.primitive.slot-role=standby` |
| `retained-restart` | `start` the same container on its retained disk | Process ID | `die` followed by `start`. An earlier verified leader kill on that container supplies the exit for its first subsequent start. |
| `rustfs-unavailable`, `rustfs-returned` | `stop`, then `start`, the execution's RustFS container | RustFS | `die`, then `start`, of the container labelled `io.cellar.primitive.role=rustfs` |
| `old-writers-fenced` | Revoke the source generation, remove its containers and probe restarts through the [CG-13 launcher](../../../../tools/multi-raft/group_fence.py) | Every source process ID | `destroy` of each |
| `voter-disk-erased` | `erase` each fenced slot's disk | Every source process ID | The runner finds each disk absent |
| `joined-close` | `stop` with SIGTERM, then check the joined shutdown | Process IDs | `die` with exit code 0 |
| `successor-selected` | `redeploy` the three original voters onto the declared successor. Each must bind the active successor under the class schemas it admitted before the restart. | The three process IDs | `die` with exit code 0, then `start`, of each |

The remaining faults are application-level observations: movement, archive debt,
reclamation, restoration, tokens and cancellation. Each scenario slice defines
them.

During the execution, the runner streams `docker events` for the execution's
label into `journal.jsonl`. `check-run --journal` refuses a run whose physical
fault events lack their matching Docker events, each found after those of the
fault before it. The assembled report cites the same journal by content hash.
The independent verifier repeats the journal check against the voter processes
and fault sequence in each cited observation.
fault before it. A Docker run must supply its journal. The journal comes from
the Docker daemon, not from the test, so a test cannot claim a fault that did
not happen. The assembled report retains the hashed journal and the independent
report verifier checks it again.

Fencing uses the CG-13 launcher's ledger and signing key. As in CG-13, both stay
on the lab host and never enter a container. The launcher is Python, so the
disaster slice decides how the driver reaches it: as a subprocess, or through
the runner on the driver's request.

## Drivers

Each case function orchestrates its scenario:

1. Open the plan, refuse another case's plan, and open one evidence handle per
   cell.
2. Connect to the deployment, and verify the groups and their occupancy.
3. Let each family driver in the plan create its resources and run its baseline
   operations through every path.
4. Run the scenario's fault schedule. Call the family drivers at each phase:
   before the fault, with work pending across it, during it and after recovery.
5. Collect each family's ledger records into its cells. Record the groups and
   fault events in every cell.
6. Seal and finish every cell, then fail if any family failed.

A family driver serves one or more entries:

```rust
trait FamilyDriver {
    /// Each symbol this driver exercises, with the paths that exercise it.
    fn coverage(&self) -> &'static [(&'static str, &'static [Path])];
    async fn prepare(&mut self, lab: &Lab) -> Result<()>;
    async fn phase(&mut self, phase: Phase, lab: &Lab) -> Result<()>;
    fn records(&mut self, cell: &Cell) -> Vec<Record>;
}
```

Ledger records follow these rules:

- **Identity.** A record keeps the operation's original identity: the command ID
  on the `sdk` path, and the application operation key on stateless paths. An
  operation that exercises several symbols adds a `/symbol` suffix to each record.
- **Expected values.** They come from the driver's own model of the scripted
  workload, computed before the call.
- **Observed values.** They come from the response, plus an independent
  linearizable read through another slot for the state digest.
- **Proof.** A commit carries the namespace minimum's proof: Quorum or S3 in a
  Quorum namespace, and S3 in an S3 namespace.
- **Refusals.** A refusal keeps its typed error code. Documented refusals, such
  as `Database::dump`, must return their recorded code.
- **Duplicates.** Duplicate commits are counted from independent state, never
  from responses.

Without a plan, a case function checks that each of its drivers covers every
symbol of the entries that driver serves, then returns. CI therefore fails when
a new export joins an entry without driver coverage. That pass emits no marker,
so it is not evidence. A plan that names an entry with no driver in its case is
refused. A case with no delivered driver is ignored with its blocker and fails
when run; the [case driver map](#case-driver-map) lists them.

## Case driver map

This map records each formal case's entry point, planned cells, delivered
drivers and blockers, including per-cell state and the eight scoped
scenarios added after #283. The counts come from
`primitive_runner.py plan` over the partial inventory. A cell is
driver-backed when the runner can deploy a driver for its execution. It
still needs a passing source-pinned Docker and RustFS run.

Every case is a named test in `native_cell_groups_primitives`. A case with
no delivered driver is ignored with its blocker and fails when run. `plan.py`
therefore refuses it, and CI shows it as not passing. A case with a delivered
driver checks its drivers' coverage without a plan. Under a plan it runs
them, and refuses entries without a driver. The gaps come from the
[current audit](remaining-work.md#current-main-audit-at-f73830937), the
[priorities](remaining-work.md#priorities-after-276) and the
[handoff](handoff.md#remaining-work-in-the-users-order).

| Case | Cells (executions) | Driver-backed | Delivered drivers | Open drivers and gaps |
| --- | --- | --- | --- | --- |
| 1 `capability_inventory_and_deployment_bounds` | 1,360 (672) | 0 | None. Ignored. | Deployment-bounds driver. |
| 2 `storage_sql_kv_atomicity` | 128 (64) | 128 | Node, V8 and CPython storage retry and [native Storage and scoped KV and SQL](#per-cell-event-log-retry) | Qualify the complete set on one revision. |
| 3 `async_callbacks_commit_and_retry` | 1,024 (496) | 0 | None. Ignored. | Callback driver. |
| 4 `queue_leases_ack_retry_and_dead_letter` | 80 (48) | 80 | Native Queue retry with owner-loss lease recovery. Node, V8 and CPython [Queue retry](language-adapters.md#exact-guest-queue-retry), whose 32 cells passed on Docker at `28875f213` ([evidence](progress.md#guest-queue-retry-cells-of-case-4)). | Native lost replies during broker-owned transfer, purge during delivery and the receipt-retention schedule. A dead-letter transfer is broker to broker and carries no guest state (`crates/cellar/application/queue/broker.rs:631-726`, `transfer.rs:15-41`), so its lost reply stays with the native cells. |
| 5 `event_stream_outbox_inbox_replay` | 160 (64) | 160 | [Per-cell log replay](#per-cell-event-log-retry) checks a receipt after pruning. Native outbox and inbox retry. The probe sources one stream lane, and its signed Raft effect lane delivers to the probe's own inbox; one effect reply per path is lost and replayed. On the sdk cell the stream leader also commits one append and drops its reply once; the source reconciles it through the retained receipt, and the stream holds the note once. The outbox cells need a `QUALIFICATION_SQL_REPLY_LOSS=1` image. Native EventStream retry: each path pages, leases, delays and acknowledges, resets past a lease so the old generation's receipt is refused, and loses and replays one acknowledgment. Recovery holds retention behind a required reader, expires and resets the slower readers once it drains, seals and retires the resource, and redeploys every voter onto its declared successor. The admin-only `event-catalog` entry sends the signed catalog list and retirement-proof requests of `FleetClient::event_resources` and `FleetClient::event_retirement_proof` to a voter's peer listener and decodes the replies into the SDK's catalog types. It pages the first resource's catalog before and after the SDK path retires it and reads the terminal proof. A namespace the SDK refuses is refused at the node too. | The inbox receipt's lost destination reply, source settlement after restart or transfer, and durable versus ephemeral pipes. Cold EventStream activation misses its 3-second deadline. |
| 6 `workflow_steps_waits_retries_and_cancel` | 96 (32) | 0 | None. Ignored. | Global and cell-local workflow drivers. |
| 7 `alarms_cron_occurrence_identity` | 80 (48) | 0 | None. Ignored. | Native, JavaScript and Python alarm and cron drivers. |
| 8 `blob_filesystem_recovery_closure` | 128 (64) | 0 | None. Ignored. | Payload closure driver. |
| 9 `http_rpc_and_cross_cell_effects` | 160 (96) | 32 | Node, V8 and CPython named-cell retry | Native HTTP/RPC and named-binding drivers, and guest HTTP/RPC drivers. |
| 10 `websocket_reconnect_and_stale_owner` | 80 (48) | 0 | None. Ignored. | Native and guest WebSocket drivers. |
| 11 `container_restart_and_fencing` | 48 (16) | 0 | None. Ignored. | Container provider driver. Volume recovery fencing is designed but unimplemented. |
| 12 `stateless_bindings_and_ephemeral_resources` | 64 (32) | 0 | None. Ignored. | Acceptance driver for auxiliary APIs and codecs. `primitive_case12_retry_probe` is diagnostic. |
| 13 `public_sdk_native_axum_cli_admin` | 80 (16) | 0 | None. Ignored. | Public ingress driver across the SDK, native HTTP, Axum, CLI and admin paths. |
| 14 `leader_loss_quorum_refusal_and_restart` | 1,344 (656) | 112 | Managed SQL, KV, KV operator, identified KV and Queue. Node, V8 and CPython managed storage. | Unmanaged replacement for every entry, and leader phases for the remaining entries. |
| 15 `split_merge_placement_and_wakeup` | 1,184 (496) | 0 | None. Ignored. | Movement fault driver: split, merge, placement, park, wake and controller restart. |
| 16 `archive_outage_reclaim_and_recovery` | 912 (384) | 0 | None. Ignored. | Archive outage fault driver. |
| 17 `zero_quorum_fresh_incarnation` | 912 (384) | 0 | None. Ignored. | Zero-quorum disaster driver. CG-13's `rustfs_disaster` profile has no run. |
| 18 `cancellation_capacity_and_joined_shutdown` | 1,344 (656) | 0 | None. Ignored. | Shutdown fault driver. |
| 19 `feature_modes_and_cutover` | 240 (240) | 0 | None. Ignored. | Drivers for the RF3 `native-no-default` and `mixed` cells, and slot plans for the Fleet and bucket cells, which the runner refuses today. |
| 20 `complete_coverage_evidence` | 0 | 0 | Retained report verification via `campaign-case`. | The validator's own case. It needs every required cell to pass on one source. |
| 21 `activation_storage_backend_bridge` | 48 (16) | 0 | None. Ignored. | `raft-sql-effects` driver. |
| 22 `async_nested_transactions_and_output_gates` | 432 (208) | 0 | None. Ignored. | Nested transaction driver. |
| 23 `external_execution_fence_and_reconciliation` | 176 (80) | 0 | None. Ignored. | External fence driver. |
| 24 `due_work_recovery_without_requests` | 432 (208) | 0 | None. Ignored. | Due-work driver. |
| 25 `payload_reference_publication_and_gc` | 48 (16) | 0 | None. Ignored. | Blob payload driver. |
| 26 `sql_sessions_kv_ttl_and_revision_conditions` | 208 (128) | 176 | Native SQL, KV, KV operator and identified KV retry. Node, V8 and CPython SQL retry. | JavaScript and Python KV binding drivers. |
| 27 `filesystem_descriptors_transactions_and_gc` | 80 (48) | 0 | None. Ignored. | Native and guest filesystem drivers. |
| 28 `receipt_retention_pruning_and_recreation` | 464 (224) | 0 | None. Ignored. | Receipt horizon driver. |
| 29 `schema_definition_and_deployment_changes` | 912 (432) | 0 | None. Ignored. | Schema change driver. |
| 30 `clock_discontinuities_and_timer_generations` | 192 (64) | 96 | KV and Queue clock drivers, on Docker only | Alarm, cron and Workflow clock drivers. The extent-S3 KV clock deadline stays open. |
| 31 `coverage_manifest_and_rejection` | 0 | 0 | The catalog check, rejection suite and `plan.py` refusals | The reviewed inventory and a passing catalog and export audit. |
| 32 `fleet_bucket_regression_and_no_fallback` | 48 (48) | 0 | None. Ignored. | Fleet and bucket slot plans. |

Each case name omits its `primitives_` prefix. Of the 12,464 planned cells,
784 are driver-backed. The next drivers reuse the delivered ones. The guest
KV retry driver completes case 26 once the KV receipt witness lands. Leader phases for the
remaining stateful entries extend case 14.

Without a plan, cases 14, 26, 30 and 31 pass at `f4da0ed7d`. #329 moved
the six `KvExpiry*` witness symbols from `kv-binding` to `unclassified`, so
the native KV binding driver's coverage check no longer refuses `kv-binding`
plans. It also re-pinned the SDK roots that case 31's catalog check reads.
Case 14's 24 Queue cells have passing Docker runs in the
[Queue managed leader matrix](#queue-managed-leader-matrix).

### Per-cell event log retry

```sh
python3 tools/multi-raft/primitive_runner.py plan --entry cell-event-log --entry cell-kv-sql --entry cell-storage --scenario retry
```

Three entries each run the activity transaction on three public paths in
16 RF3 deployments. Case 2 runs native Storage and scoped KV and SQL
separately. Case 5 records the per-cell log inventory. The driver saves one cursor per path
on the same probe cell. Each subsequent command
aborts a savepoint containing KV, SQL and log writes, then commits a KV
marker, a structured index entry, a SQL row and an append together. The
probe verifies a stale conditional update changes no rows, reads the KV
index one key at a time and compares the results to ordered SQL rows. A relay
drops each successful reply. A linearizable query through another voter
checks the window after each loss.

All three losses precede replay. With two cells in the group, the sibling
first commits the same command IDs with different payloads. Independent
reads of both cells must preserve their respective results. With two
records retained, the SDK record at sequence 4 has already been trimmed.
Replaying each original command ID
and deadline through a different voter must return its original sequence
and payload with the requested durability. The verifier reconstructs the
receipt and state digests for each path. It requires sequences 5 and 6,
`CursorExpired` reporting 5 for all three saved cursors and no discarded
business marker. A development run checks the driver and evidence format.
Acceptance requires the constrained campaign.

The native Storage run checkpoints each caller through an asynchronous
transaction and sync. It rolls back an erase inside a savepoint and
completes a split SQL import. Each lost command adds a raw SQL row, one JSON
value and four structured copies in the activity transaction. A committed
query checks the checkpoint set, compares the row with point, list and
cursor reads, and checks for extra keys. Holding the maximum number of
open SQL cursors must produce a typed `CountLimit` refusal. Closing one
cursor must permit another query. The ledger binds the additional row to
the original receipt.

For the events target, the command port can answer before activation ends.
The runner checks both `/observe` and the public `/.well-known/cellar/health`
before launching the case. The development runner polls all three peers in
each round so one peer waiting for quorum cannot prevent a retained startup
restart of another peer. The normal restart limit and deadline still apply.

### Cross-family schedules

Cases 1, 3, 8, 22, 23, 24, 28 and 29 require 4,928 cells in 2,384 executions.
The verifier checks the entry sets and ordered faults in
`primitive-coverage-requirements.json` against its own specification.
A missing, repeated or out-of-order cut fails verification. Every scenario below keeps the full RF3
axes: both image modes, both namespace kinds, both minima, occupancies one
and two, and every public path of each listed entry. A listed native entry
also covers its JavaScript and Python entries on their SDK path. Ledger
rows keep the current contract: symbol, original identity, expected and
observed outcome, durability proof and duplicate commits counted from
independent state. Each fault kind is an observed event whose subjects
the verifier binds, as it does for the leader and Queue crash events.

The runner passes faults in contract order. For these eight schedules, use
ledger identities as the subjects of refusal, reconciliation and completion
events. A refusal must have a matching typed error. Resumed work, resumed
obligations and restored payloads need committed rows. An ambiguous submission
and its reconciliation must name the same operation. Process faults still
name actual voter processes.

Each closure payload includes a unique `identity` matching an acknowledged
and restored operation, a `payload_proof` of `s3` or `provider`, and hashed
`restored` and `metadata` artifacts. The verifier checks their respective
`expected_sha256` and `expected_metadata_sha256` against the actual files.
This payload proof supplements the row's requested durability proof.

The per-cell KV and SQL, workflow and event log entries all participate
in bounds, callbacks, nested transactions and redeployment. Event logs
also participate in receipt pruning and recreation. Their local transaction
and durability paths require separate drivers from the global services.

**Case 1, `bounds`.** Cells come from every entry.

- Faults: `bounds-refused`, `fallback-absent`, `bounds-admitted` and
  `provenance-refused`. The CLI or admin path first deploys the
  representative application with an insufficient explicit budget, such as
  the 1 KiB SQL envelope against a 60 KiB signed inbox envelope. That
  deployment must refuse before activation. No group, cell or provider
  resource may exist, and no Fleet or bucket backend may serve it. The same
  application then deploys with a valid bounded profile and serves every
  path. Requests that carry caller-supplied internal provenance fields
  must refuse.
- Checks: the refusal names the deployment revision and the violated bound:
  envelope, result or receipt, image, staging or scheduler. No group history
  for that revision precedes the admission. The admitted rows carry the
  minimum's proof. The refused rows carry the typed deployment error.

**Case 3, `callback`.** Cells come from every replicated entry that a cell
or callback calls. This excludes the admin-only `kv-operator-revisions`.

- Faults: `callback-held`, `await-unlocked`, `callback-reentered`,
  `callback-cancelled`, `commit-reply-lost`, `leader-killed` and
  `same-id-reconciled`. A callback holds after its first private write
  while it awaits external I/O. A concurrent request to the same cell must
  complete during the await. The callback reenters its cell, the client
  cancels another invocation, and the leader is replaced while a callback
  is held.
- Checks: each transaction's row uses its invocation identity and
  transaction ordinal. Success is never observed before that transaction's
  commit cut. A cancelled transaction is absent or committed once in
  independent state. A retry under the original identity returns the
  original outcome without replaying a committed mutation.

**Case 8, `closure`.** Cells come from `blob`, `filesystem` and the guest
filesystem entries.

- Faults: `payload-acknowledged`, `log-reclaimed`, `payload-missing`,
  `admission-refused`, `old-writers-fenced`, `voter-disk-erased`, `fresh-incarnation` and
  `closure-restored`. The workload acknowledges conditional, ranged,
  checksummed writes with metadata at the requested durability. The lab
  reclaims logs and older cuts, then removes or corrupts the payload behind
  a reference that is not yet admitted. That reference must refuse
  admission. Fresh voters then restore from the closure alone.
- Checks: the ledger's payload rows must hash the restored bytes and
  metadata. Condition, range and checksum rows keep exact results. A
  payload commit carries an S3 or provider proof, never Quorum metadata
  alone. Restoration follows the reclamation.

**Case 22, `nested`.** Cells come from `cell-storage`, `sql-binding`,
`raft-sql-effects` and `filesystem`, with their guest entries.

- Faults: `transaction-held`, `leader-killed`, `continuation-released`,
  `stale-settlement-refused`, `output-gated`, `commit-reply-lost`, `submitted-ambiguous`,
  `rejection-proven` and `same-id-reconciled`. The workload runs
  synchronous and asynchronous transactions, nested children,
  read-your-writes, rollback, panic, reentrancy and dropped futures. It
  holds one callback after its first private write, replaces the leader
  and then releases the old continuation.
- Checks: rows keep the invocation, transaction and command identities.
  Their outcomes distinguish local return, Quorum commit, output release
  and sync. Independent state shows each atomic transaction whole or
  absent. An uncertain row may resolve only to its own proven outcome, and
  a later rejection cannot remove it. The stale settlement refuses.

**Case 23, `fence`.** Cells come from `workflow`, `container` and the
native and guest `http-rpc` entries, with their providers.

- Faults: `intent-committed`, `callback-held`, `leader-killed`, `split`,
  `merge`, `stale-result-refused`, `generation-fenced`,
  `provider-unavailable-refused`, `commit-reply-lost` and
  `same-id-reconciled`. The workload commits the external intent before
  dispatch. It holds the callback past its timeout across leadership
  replacement and movement. It also tests provider lookup and idempotency
  retention.
- Checks: one external identity survives every retry, timeout, leader
  change, movement and recovery. The provider's own execution ledger shows
  that it rejected the superseded generation and that the work remained
  owned. No superseded result write commits. An arbitrary HTTP target may
  keep an unresolved row only under its documented at-least-once or unknown
  contract. An adapter that needs fencing refuses when fencing is
  unavailable.

**Case 24, `due-work`.** Cells come from `alarms-cron`, `outbox-inbox`,
`event-stream`, `filesystem`, `container`, `queue` and `workflow`, with
their guest entries.

- Faults: `work-due`, `leader-killed`, `parked`, `woken`, `work-resumed`,
  `generation-isolated` and `undeployed`. Each work reason persists an
  obligation with its generation. Leaders are then killed or parked and
  woken with no client traffic. Completing one installation must leave
  every other reason and generation pending. Undeploying the code keeps
  recovery-only obligations and refuses fresh business work.
- Checks: no client request events fall between `work-due` and
  `work-resumed`. Each reason and generation completes exactly once in
  independent state. Each voter's timer, task and connection counts stay
  independent of the idle cell count at both occupancies. Fresh work after
  the undeploy carries the typed refusal.

**Case 28, `horizon`.** Cells come from `sql-binding`,
`kv-stateless-identity`, `named-cell-bindings`, `outbox-inbox`, `queue`,
`event-stream` and `workflow`, with their guest entries.

- Faults: `receipt-retained`, `receipt-pruned`, `retention-expired`,
  `stale-refused`, `purged`, `recreated`, `cell-moved`, `archive-restored`
  and `partial-transfer-settled`. The schedule drives command, inbox,
  Queue transfer, stream acknowledgement and Workflow receipt horizons.
  It includes explicit pruning, retention expiry, purge, deletion and
  recreation, movement and recovery from an archived cut.
- Checks: a retry before expiry returns the exact original outcome. After
  expiry, each API returns its documented stale, unknown or ended
  deduplication result. High-water marks reject old identities after
  recreation. Partial batch and DLQ transfers settle once per original
  identity. Collection leaves outstanding deliveries and other families'
  tables unchanged in independent state.

**Case 29, `redeploy`.** Cells come from every replicated entry with a
framework schema: `cell-storage`, `sql-binding`, `queue`, `event-stream`,
`outbox-inbox`, `workflow`, `alarms-cron`, `filesystem`, `blob`,
`container`, `named-cell-bindings` and `raft-sql-effects`, with their guest
entries.

- Faults: `obligations-pending`, `schema-changed`, `change-refused`,
  `mixed-refused`, `stale-executor-refused`, `undeployed`, `redeployed`
  and `obligations-resumed`. Pending Queue messages, Workflow steps, streams
  and cleanup work cross the supported change path. An unsupported or
  incompatible change must refuse before activation.
- Checks: each pending obligation keeps its identity and completes once
  after the change and after the redeploy. The refused change records the
  existing contract. Voting members never hold mixed incompatible contract
  digests. Stale executors and client contracts carry typed refusals. The
  namespace's existing Fleet data and backend stay unchanged.

## Public paths

The inventory names paths but does not define them. This design defines each
path by how the driver's request reaches the application code that calls the
entry's symbols:

| Path | Entry point |
| --- | --- |
| `sdk` | A canonical command or query to a registered Raft cell, with an explicit command identity, through the daemon's command ingress |
| `native` | An HTTP request to a native fetch handler on the daemon's public listener |
| `axum` | An HTTP request served by `AxumApplication` on the same listener |
| `cli` | The compiled `cellar` CLI |
| `admin` | The admin API |

For `sql-binding`, the `sdk` path's cell handler calls `Context::sql`, as the
native and Axum handlers do.

Retry identity differs by path:

- **Canonical commands.** A command keeps its command ID, and a retry replays its
  receipt.
- **Stateless handlers.** The host allocates a SQL binding command's identity.
  After a lost response, the `native` and `axum` drivers retry with the same
  application operation key. The handler records it in the same SQL batch as
  its effect, and a retry returns the recorded result.
  A stateless KV text write may opt into a target command identity with
  `PutIdentity`. The Native and Axum retry driver captures the enrolled target
  history, loses the successful reply, and resends the same input, client,
  sequence and horizon through another voter. Independent reads verify the
  committed value and expiry and a changed input fails with `CommandConflict`.

Whether stateless cells may satisfy `same-id-reconciled` this way is a decision
for review.

## Results, retries and the report

After each execution, the runner stores the exit code, the redacted output and
the journal. It then runs `check-run`, with the journal, on every cell.

A settled partial commit on shared Raft uses the ledger outcome
`interrupted`, error code `Interrupted`, and a positive `checkpoints` count.
The observation must match the predicted count, result and state under the
original command identity and carry its required Quorum or S3 proof. A partial
commit does not count as a fully committed operation. The `retry` scenario
requires the original operation to settle without interruption. Both `retry`
and `leader` refuse unresolved operations.

- **Failures.** A failed execution keeps its directory, and its attempt never
  satisfies a cell.
- **Reruns.** A rerun gets a new execution ID.
- **Citations.** The report cites one passing run per cell. `attempts.json` lists
  every attempt, including the failures.

`assemble` writes the format-1 report. It contains:

- the source revision and source input digest;
- the contract digests;
- executable manifests for each image's roles and feature;
- one run per cell, with its command, output, Docker journal, observations and ledger.

Docker executions stage their binaries and guest packages by feature and
immutable image ID. Assembly selects the manifests from the recorded test
path and checks all four hashes against the cell context. This allows the
outbox reply-loss image and the ordinary voter image to contribute to the
same source-pinned report.

The report's status is `acceptance` only when the inventory is reviewed and every
cell has a passing run; otherwise it is `failed` or `diagnostic`.
`plan.py check_evidence` then runs the independent verifier on it.

`run --shard I/N` selects a fixed share of the executions. `assemble` merges
shards built from the same binaries and source.

## Capacity

The dependent receipt probes accept managed native RF3 SQL leader profiles
at occupancy two, with either image form and durability minimum. On Docker,
select `--probe binding-capacity-forwarded-source` or
`--probe binding-capacity-forwarded-target` and one execution such as
`--only sql-binding-leader-mes2`. Use `--probe binding-capacity` for the
same-group control. Each probe retains the five-second command and kill
budget and the 60-second reconciliation budget. The test checks the
original parent and child receipts, the full 128 KiB target, the configured
minimum and image form, the exact SIGKILL, and the clean exit of both
survivors. The runner records these probes as diagnostics.

A lane runs one execution at a time, and needs:

- one CPU and 3 GiB for each running slot;
- one CPU and 2 GiB for RustFS;
- one CPU for the test and CLI.

No scenario runs more than four slots at once, because old voters stop before
fresh ones start. A lane therefore needs six CPUs and 16 GiB. A standard
four-CPU GitHub runner would oversubscribe the voters' CPUs, and CPU contention
confounds the five-second request deadlines. Use eight-CPU Linux runners or a
dedicated host.

At an assumed three to five minutes per execution, the default batching needs 90
to 145 lane-hours. Twenty lanes would finish in five to seven hours. The first
slice replaces this estimate with measurements.

## First slice: SQL binding under retry

The first slice delivers evidence for `sql-binding` (49 symbols) under `retry`,
through the case `primitives_sql_sessions_kv_ttl_and_revision_conditions`. Its
matrix is 48 cells: both images, both namespace modes, both minima, both
occupancies and three paths. The default batching gives 16 executions of three
cells each. Managed namespaces come first, with 24 cells in 8 executions.
Unmanaged namespaces follow, with static layouts.

The slice builds:

1. The plan and `platform` contract, in the evidence library, the verifier and
   `check-run`, with refusal tests.
2. The runner: planning, the development and Docker platforms, provisioning, the
   journal, `check-run` and `assemble`.
3. `examples/primitive-coverage`, with SQL handlers on all three paths that
   exercise every symbol.
4. An image that builds the application, CLI and test executable from a committed
   source.
5. The case orchestrator, and the SQL family driver for `retry`.

Symbols map to operations like these:

| Symbols | Operation and expected outcome |
| --- | --- |
| `Context::sql`, `Database::migrate`, `Database::migrations` | A committed migration; the migration list is observed |
| `Database::prepare`; `PreparedStatement::bind`, `bind_json` and `run`; `ExecResult` | A committed write, with its result and state digests |
| `Database::batch`, `Session::batch` | An atomic commit. A failing batch is refused with its typed error and leaves the state unchanged. |
| `PreparedStatement::all`, `first` and `raw`; `ResultSet`, `ReadMeta` | Reads observed through the command path |
| `Database::prepare_read_only`, `ReadOnlyStatement` and its methods, `ReadResultSet` | Observed read-only queries |
| `Database::with_session`, `Session::prepare`, `Session::get_bookmark` | Observe the primary bookmark after a session write and resume that exact bookmark through a different voter |
| `Database::batch`, `Session::batch` | Refuse a batch containing a statement prepared for a different database. A failed session batch leaves both the rows and bookmark unchanged. |
| `Database::exec` | A committed multi-statement execution |
| `Database::dump` | Refused with `SQL_ERROR` |
| `Error` and its constructors, `BindValue` and its methods, the limits and constants | Observed through the operations above: typed failures, bound values and configured limits |

In each execution, the `retry` faults hit one write per path. The relay drops the
write's reply after commit. The retry with the same identity returns the original
result, and the state shows one effect.

For SQL binding, KV binding and identified stateless KV, the runner matches
each lost reply and replay to the same operation in that path's ledger.
SQL and SDK KV record the recovered write with its required durability.
The Native HTTP and Axum KV binding cells also read the original value,
metadata and expiry through their public adapter on an independent voter.
Their ledger links that readback to the signed put identity. For a
`leader` execution, the loss precedes the kill and the replay follows the
replacement's retained restart.

This slice qualifies only those 48 cells, on the Docker platform. Other
scenarios, entries and feature modes stay open.

## Development status

The third increment's Docker slice passed all 16 SQL `retry` executions and
48 independently checked cells at `8c0b576d3`. It used independent voter
containers and real RustFS in both namespace modes, image modes, durability
minima and occupancies. The assembled report has diagnostic status. The
[handoff checkpoint](handoff.md#runner-verification-checkpoint) records the
source and evidence location.

The diagnostic `primitive_sql_leader_minority_probe` prepares all three SQL
paths, places both group leaders on one voter through the public transfer
API and cuts it and a second voter from the quorum. It checks that the
remaining voter refuses writes and strong reads, reconnects the follower,
waits for fresh terms and catch-up, then checks the original state before and
after the killed voter's retained restart. It emits no acceptance marker.

`primitive_sql_managed_replacement_probe` also measures and qualifies the
standby, then uses fleet reserve and reconcile operations for each namespace.
It replaces the reconnected follower. After a fresh quorum read shows the
standby in the first stable roster, the driver restarts and requalifies the
killed voter. The fleet needs live closure probes from former seed owners
before it settles the movement. The probe rechecks both original group
histories and the SQL state after both moves complete. The overlap needs six
CPUs and at least 14.5 GiB in the Linux lab. The probe still needs a Docker
run. Unmanaged membership and full `leader` acceptance remain open.

An unmanaged group's static birth record authorizes the initial physical
roster. Its learner seed and membership controls are internal. Unmanaged
replacement needs a public operator authorization for the exact new node,
member, disk, process and current history and membership revision. It must
durably resume seeding, catch-up and joint promotion after a lost reply, prove
the new stable roster to a fresh quorum, and fence later starts by the removed
voter. The [unmanaged recovery fence](protocols.md#zero-quorum-recovery-and-transition-closure) serves
whole-group disaster recovery with a fresh history. The leader-loss case
requires preserving the existing history. Its oracle must also restart a
different, still-authorized voter on the retained disk.

The second increment delivers the slice in development form:

- **Runner.** [`primitive_runner.py`](../../../../tools/multi-raft/primitive_runner.py)
  `plan` batches cells with the default batching, giving the counts above.
  `run --platform development` stages the executables under the report, starts
  the execution's RustFS, provisions, starts every slot and writes the plan and
  contexts. It then runs the exact case from the report root, keeps its
  redacted output, and checks each cell with `check-run --development`.
  `attempts.json` lists every attempt, failures included.
- **Plan.** The plan also lists each slot's role, process and endpoints, and
  the execution's RustFS.
- **Application.** [`examples/primitive-coverage`](../../../../examples/primitive-coverage/README.md)
  serves the `sql-binding` operations on all three paths, in managed or
  unmanaged namespaces.
- **Driver.** `native_cell_groups_primitives` runs the case through
  `cell_group_primitive_driver.rs`, with the SQL family driver in
  `cell_group_primitive_sql.rs` and the relay in `cell_group_primitive_relay.rs`.

Development runs differ from the Docker design in these ways:

- **Voters.** Managed voters start one at a time because each roots its cold
  boot with a fleet compare-and-swap. Unmanaged events voters start together
  so all peers can participate in initial activation. Other unmanaged targets
  keep the serial start. The development processes run without resource limits.
  Each records `unconstrained:<pid>` as its cgroup, with the requested limits.
- **Provisioning.** The voter's `provision` mode creates the namespaces. In
  managed mode the first voter then admits capacity and creates both first
  groups through `RaftFleetControl`. The plan binds the compiled CLI, but only
  the Docker increment provisions through it. `RaftFleetConnection` cannot
  name a namespace's durability minimum, so `RaftFleetControl::connect`, which
  `cellar-admin` uses to serve the CLI, refuses an S3-minimum managed
  namespace. The voter opens its declared namespaces with
  `RaftFleetControl::new` instead.
- **Proof.** An `sdk` commit records its receipt's durability. A stateless commit
  records the database namespace's minimum, which the host enforces before it
  acknowledges. Neither is an independent observation of archive coverage.
- **State.** Every path's state digest comes from the native handler's `state`
  operation on another voter: linearizable read-only queries of the path's rows
  and operation keys, and its migration ledger.
- **Budgets.** A probe command in an S3-minimum namespace waits for archive
  coverage of the probe's checkpoint, of each dependent binding call and of its
  own receipt. The driver therefore gives each `sdk` command a 30-second budget;
  stateless handlers keep the daemon's 15-second operation deadline.
- **Unresolved requests.** Under load, a deadline can still expire. The
  application reports a failed binding call or dispatch as unresolved, never
  as a typed SQL refusal. A command ID or keyed write that comes back
  unresolved is resent with its original identity for up to a minute, and the
  test's standard error records each resend. A stateless mutation without a
  key is never resent, so its execution fails. The relay loses only a
  successful reply; any other reply returns, and the faulted write is resent
  with its identity.

Development runs also found two behaviors that the Docker increment must
resolve before its runs can pass reliably:

- **Unfinished invocations.** When a probe command fails during a dependent
  binding call, the probe cell can retain the unfinished invocation. Public
  receipt lookup then answers `Uncertain` to every same-identity resend, so the
  driver cannot reconcile the command within its one-minute window. A
  dependent call that loses its reply after committing also fails the probe
  command this way. Other unresolved probe commands were refused `Unavailable`
  on every resend for the same window.
- **Startup refusals.** On a loaded host, a first-group publication, a cold
  boot's fleet catalog write or a provisioning catalog write came back
  unconfirmed, or a node lease expired during startup. The voter then refused
  startup, or provisioning failed, so the execution stopped before its case.
  The example now retries transient first-group startup failures against the
  same configured physical history within the existing provisioning deadline.
  This still needs a loaded run. Initial catalog provisioning and expired
  node leases require their own reconciliation.

For a streamed KV get that falls back to the command path, diagnose the target
with `--voter-log 'warn,cellar::raft::sql_ingress=debug,cellar::raft::kv_payload=debug,cellar::raft::sql_publish=trace,cellar::raft::group_archive=debug'`.
The KV payload markers share the target command ID. They separate the
checkpoint before protection, object-store pin entry and return, and the
resumed writer's confirmed dependency. Compare the final command result with
archive publication to identify a remaining proof wait. Keep the original
stateless request deadline and durable pin protocol.

For a canonical SDK SQL or KV request that fails after retained restart, add
`cellar::primitive::sdk_binding=debug` to `--voter-log`. Find the request's
command ID in the originating voter's `dispatch` event and correlate its
operation and body digest across the voter logs. Trace one request at a time
when identical bodies are possible. `callback_entered` places
the request at the probe binding. `callback_finished` records whether the
binding returned successfully. A successful callback followed by a failed
`dispatch_finished` places the remaining wait after the binding returned.

The local managed extent/Quorum SQL retry run reached the case without voter
restarts. The independent state read caught that the lost SDK HTTP 200 had
recorded a typed SQL refusal. The voter now returns HTTP 422 with the original
refusal receipt, so the relay can forward it. The two statements in the keyed
write batch were corrected before repeating the run. The repeat passed all
three public path checks under `sql-binding-retry-meq1` on the development
platform. The Docker execution is still required.

These runs are never evidence, and no cell has evidence. Their results are in
[progress](progress.md#cg-17-primitive-runner-and-development-platform).

## Constrained SQL retry matrix

At source `313acc57b`, all 16 Docker SQL `retry` profiles passed across
materialized and extent images, managed and unmanaged namespaces, Quorum and
S3 minima, and occupancies one and two. The independent checker accepted all
48 SDK, Native HTTP and Axum cells with 60 records and two RF3 group histories
per cell. All voter processes exited zero. The campaign used the same
source-pinned image for the pilot and the remaining 15 profiles.

The retained report has SHA-256
`b995e93cdf1ffcdf4101c2b78c8f3fb048a8981597d44a1ef90146c11988da5f`.
The report status is diagnostic while the remaining primitive/scenario
matrix and inventory review are open.

The first constrained KV retry pilot at the same source used managed
extents, S3 minimum and occupancy one. The SDK streamed-value put and
streamed read had passed when the sixth SDK binding call, a JSON read of
inline text, returned an ambiguous HTTP 504. The SQL publication trace shows
the preceding SDK probe sequence through five. It contains no accepted
source publication for sequence six during the attempt. The run stopped
before the lost-reply schedule and produced no cell evidence. All three voters
exited zero.

The retained attempt manifest has SHA-256
`ae8eaaac92237a6b133a5b7045fd5848e6b886d0fb677f5f6999fd612d26c6f1`.

The same constrained KV profile at `c06bd071b` stopped earlier. Slot 0
reopened a retained disk from the first campaign and refused `WrongIdentity`
on its initial boot and both retained restart attempts. Both host reports
ended in `report`, which the old runner used as its guest directory key.
The runner now allocates a fresh guest root per invocation. The retained
voter log has SHA-256
`2df1eb2dd00a3f230ece57671baf94ed0e740686ba04b2a92fa4211157769dff`.

The first constrained KV clock pilot at `6dff61e55` stopped before the
clock schedule when its three-voter run had no physical-control mailbox.
The retained attempt manifest has SHA-256
`2efd222f244838d2dca2ed1a1ec7f6ca4d2948f827368de13117b3a518127dda`.
The runner now opens the mailbox for clock executions with three voters.
The follow-up clock pilot at `c06bd071b` hit the same retained guest disk
collision before reaching the control mailbox. Its voter log matches the
KV retry log digest above.

The constrained materialized/Quorum Queue retry pilot at `c06bd071b`
started three voters. An SDK batch submission returned ambiguous HTTP 504
with `Execution(Refused(Unavailable))` before the reply-loss drill. Its
attempt manifest has SHA-256
`cb96aadfd827a095c838df7f95e7845dbd4a0e6b73895d31c8778bd4ed8dba5c`.

The managed materialized/Quorum Docker SQL leader pilot at `bfb95113b`
observed the dependent SQL commit, killed the owning container with exit 137
and verified the original parent's typed `Interrupted` receipt with one
checkpoint and one retained child effect. The second voter was disconnected
for the minority check. Its object-store node lease expired, the process
self-fenced, and the planned bridge reconnect failed because the process
had exited. The run stopped before replacement and produced no cell evidence.
The attempt manifest has SHA-256
`230b253662ab6f052caec829a6d2fcf5a5fca706efcdee53bdebf4aeafade55f`.

The case 14 driver now uses the documented second-voter kill and retained
restart for minority admission and catch-up on both platforms. The same
minority request and applied-position checks still gate advancement. The
SQL minority diagnostic separately isolates Raft traffic while retaining
object-store lease access.

## Constrained KV retry and retained readback

At `c06bd071b`, the managed extent/S3 retry profile at occupancy one passed
SDK, Native and Axum across two groups. The independent verifier checked 97
records and matched the lost and recovered operation IDs on each path. The
attempt manifest has SHA-256
`3c6123f0b454419e8bbf3650231108819732590aa467a8b234440519823db9e8`.
The remaining constrained retry profiles and the combined source are open.

At `28848bdfc`, the signed KV operator retry passed on Docker with
RustFS for managed extent/S3 and materialized/Quorum at occupancy one.
An independent voter observed the committed revision after the lost reply.
Replaying the signed edit returned the same receipt, and changing the input
under that identity refused. The verifier checked four records across two
groups and six fault observations in each profile. The scoped report is
diagnostic and has SHA-256
`d9dae1f1f951df9565da4cdc9701684f909f2e5bd0d4c7bebf61c931fcaf1d07`.

The leader driver keeps the original text, bytes and external stream across
replacement and retained restart. It continues the original list cursor
through the restarted voter on each public path, checks metadata and expiry
against an independent voter, then runs the single and bulk deletions. The
verifier matches the readback to the restarted process and to the original
read and cursor results, including the external stream's length and digest.
The expanded physical leader run is pending.

The clock driver rewinds all voters after autonomous expiry and reads the
original key before its captured deadline to check that the value stays
absent. The committed expiry cutoff can hide expired rows during bounded
cleanup. The driver
then writes a new value at the same key and advances all clocks beyond the
old deadline while the newer value's TTL is still live. Each readback
records the successor's wall and monotonic clocks immediately before and
after the public request. The verifier ties those samples to the measured
clock changes and reconstructs the original and rearmed value, metadata and
list expiry hashes. Each cut must install the same offset on all three voters
with one confirmation in the runner journal. The verifier checks continuity
from each voter's previous offset and refuses unobserved offsets in the journal.
It rejects an absent read after the original expiry, a
rearmed read before the old expiry or after the new one, and a deadline that
differs from the public list result. At `3fbadecee`, the coordinated clock
run passed SDK, native and Axum on Docker and RustFS in managed materialized
Quorum with one occupied cell per group. Managed extent S3 reached the
rearm after the rewind and its absent readbacks, then a native readback
returned an ambiguous deadline refusal before the second clock step. The
partial report cites the three passing materialized cells. The wider clock
matrix remains due.

The retained extent S3 logs show a nearby immutable KV read finishing in
39 ms and the failing request carrying a command sequence. They lack a
method identifier for the failed request. The driver now identifies get and
list failures separately. A bounded stateless list can use the same
linearizable read path as get. It uses the current leader's list limits and
clock, the retained expiry cutoff, and the same prefix and cursor rules as
the command. It requires archive coverage at S3. The command path still
serves cold schema and pages that exceed the read result reservation. The
two focused hosted RF3 tests passed at `b8f0e90a9` with the development
store. Pagination preserved prefix, cursor and metadata without advancing
the Raft group. Get and list refused independently during missing archive
coverage and lost quorum. The extent S3 clock rerun remains due.

The traced extent S3 repeat at `a3f603f2b` stopped at the earlier absent
readbacks. The coordinated rewind left 570 ms before the first original
expiry. The public readbacks returned absence in 793 ms, and the final
sample was 223 ms beyond that expiry. The original rewind bound refused the
evidence before rearm. A repeat at `b8f0e90a9` is queued with the bounded list
change and the same clock bounds.

The positive TTL drill runs the three setup writes, absent readbacks and
rearm writes concurrently within their respective phases. The original
owner's post-commit clock and the public list's rounded expiration both bound
the wait for idle expiry. The successor samples its wall and monotonic clocks
before and after the entire batch of concurrent absent readbacks. The rewind
targets 2,500 ms before the earliest recorded original deadline and caps the
step at 5,500 ms. If the capped step would leave no time before that deadline,
the test refuses before changing those clocks. The runner keeps the production
node lease configuration and the original request and enrollment deadlines.
The readback still has to finish before the captured expiry. The separate
Docker diagnostic `--probe kv-lease-expiry` uses one KV clock deployment.
It suspends the KV leader past the unmodified ten-second node lease and
rewinds its wall clock by thirty seconds before resuming it. A public SDK
mutation in flight at resume must receive no acknowledgement. The runner
requires the joined `node_lease_expired` report and the original container's
pause, resume and exit events. The surviving quorum must keep its logical
history and serve the original value through SDK, Native HTTP and Axum.
A second voter checks the original metadata and TTL. The diagnostic emits
no acceptance marker. At `647a36fae` the probe stopped during setup with zero
cells in the KV group. It had enrolled the probe group before asking both
groups to report the target occupancy. At `58b430632` it uses the ordinary
KV preparation to enroll both groups before selecting the owner. The corrected
run reached suspension and resume at `58b430632`. The original container
reported a joined `NodeLeaseExpired` shutdown. Its in-flight request returned
HTTP 504 with an ambiguous `Runtime(Closed)`, and the probe stopped before
the surviving-quorum readbacks. The probe now accepts that reply, whose
failure the example names `Closed`, as unknown and still requires the
independent shutdown and surviving-quorum checks before reporting a pass.

Both extent/S3 clock attempts at `647a36fae` reached the coordinated rewind.
The first failed when the Native HTTP read reached SQLite and exhausted its
original deadline waiting for archive proof. The traced repeat returned the
original value on the Axum path after rewind. These runs used the aggregate
applied index, which can advance before the expiry cutoff covers all three
original writes. Main now checks a committed image for the original keys
before rewind. The constrained extent/S3 run still needs to verify the
witness and public archive-backed readbacks within the original bounds.
Both attempts verified zero cells. The attempt manifests have SHA-256 digests
`2e3d334eaeeea0fce98cf405214b1512280ae69fb4487d02a9d4a9af72cfa2ca`
and `d211b6165c0c06457a7a9936435354b0b1ae6b3bb542cfc44fac55315afd3cc1`.

The managed materialized/Quorum `c06bd071b` pilot on a fresh guest root
completed the three voter clock rewinds to -31,807 ms. The SDK readback
timed out, all three voters reported `NodeLeaseExpired`, and the report
contains no cell results. The runner interposes process-wide `CLOCK_REALTIME`,
which the node lease and primitive timers both sample. In a focused decision
core reproduction, a renewal kept the original authority during the write,
then fenced on CAS completion because the candidate expiry computed from the
rewound wall clock was below the previously observed wall time. The physical
logs did not record which renewal path each voter took. A renewal sampled
before the remembered wall time now keeps the current lease when the proposed
record would already be expired. A retry can publish only while the original
lease is still live. Lease nudges and storage replies carry both clock samples,
so an applied reply after either original deadline also loses authority.
The storage adapter checks the original wall deadline before sending the CAS
and records its wall and monotonic completion samples for fault correlation.
The original forward and backward clock checks still need a constrained run
with the renewal trace and the journal's confirmed host offset timestamps.
The case still needs the ordinary TTL readbacks within their original
deadlines and a physical refusal after ownership expires.

The Docker attempt at `18d379fe3` preceded the bounded rewind. The managed
extent/S3 clock profile changed all three voter offsets to -34,800 ms.
All three voters logged `NodeLeaseExpired`, and the SDK returned an
unambiguous 503 before the runner recorded TTL readback evidence. At that
source the ingress used the startup message for a closed service. The voter
now distinguishes those states. The clock driver also labels the original
TTL write, receipt replay, rewound readback, rearm and advanced readback.

Two leader attempts from the same source reached the replacement's retained
restart. The managed materialized/Quorum SDK read returned an ambiguous
`Unavailable`. The managed extent/S3 SDK cleanup delete returned an
ambiguous `DeadlineExceeded`. Both preserved the submitted operation
identity, and neither produced complete cell evidence. The frozen attempt
manifest has SHA-256
`b716d18cc17fa47b6dde877129369caf8cf1fef9b1c22a03f01b020bf854125b`.

## Queue managed leader matrix

At source `2e0876c78`, the native Queue driver passed all eight managed
`leader` executions of case 14 on independent Docker voters with RustFS.
They cover materialized and extent images, Quorum and S3 minima, and
occupancies one and two. `check-run --journal` accepted all 24 SDK, native
HTTP and Axum cells, each with three RF3 groups. Each SDK cell has 32
records and 12 fault events, and each native HTTP and Axum cell has 30
records and 8. All four voters exited zero in every execution.

Each execution moves every group leader to the voter that the schedule
kills. Through that leader it loses one DLQ transfer reply on each public
path. It then holds the crash batch's first delivery there after the
callback has made both decisions, and a SIGKILL removes the leader. The
successor must redeliver the same members only after the original lease,
under the next generation, and refuse the retired settlement. With one voter
left, the survivor must refuse a DLQ transfer and a strong backlog read with
`503` and an unresolved outcome. After catch-up, the standby replaces the
killed voter and restarts on its retained disk. It must serve the settled
batch and the seven dead letters without the refused transfer. Each lost
transfer then replays under its original ID without a duplicate.

| Execution | Image | Minimum | Occupancy | Seconds |
| --- | --- | --- | --- | --- |
| `queue-leader-mmq1` | materialized | Quorum | 1 | 392.3 |
| `queue-leader-mmq2` | materialized | Quorum | 2 | 376.5 |
| `queue-leader-mms1` | materialized | S3 | 1 | 383.1 |
| `queue-leader-mms2` | materialized | S3 | 2 | 384.3 |
| `queue-leader-meq1` | extents | Quorum | 1 | 390.7 |
| `queue-leader-meq2` | extents | Quorum | 2 | 382.9 |
| `queue-leader-mes1` | extents | S3 | 1 | 400.2 |
| `queue-leader-mes2` | extents | S3 | 2 | 387.3 |

The first image build, at `354ed96fa`, failed before any execution. The
structural entry-point test compiled `tasks.json` in, and the image copies
only the inventory from `docs`. `2e0876c78` reads the task list from the
checkout instead, and #330 merged with that change.

The assembled report has diagnostic status and cites 24 of the 6,560
inventory cells. The attempt manifest has SHA-256
`ef0f55f6914780f6b704fecbe9b923eb105ad5a11685d9d4153972f096eaa2a4`, and the
report `7b725938664b56201702587f383ac4b5969b5861e8c63e8996f9b1ee8cbf8a86`.

## Decisions for review

1. **Path definitions.** Accept the definitions under [Public paths](#public-paths);
   the inventory has none.
2. **Stateless retry identity.** The SQL driver uses application operation keys.
   The KV text write driver uses an opt-in SDK identity bound to the enrolled
   incarnation.
3. **Fault ownership.** Keep driver-caused faults checked against the runner's
   Docker journal, or build a runner-owned fault service. The journal gives
   independence with less machinery.
4. **Format changes.** Add `platform` to contexts and observations now, and the
   journal to the report later.
5. **Lab hosts.** Use eight-CPU Linux runners or a dedicated host for the full
   matrix.
6. **Batching.** Decide when to batch entries, minima and occupancies, once
   families are stable.

## Delivery

1. **Contract**, implemented. Plans, `platform` and `check-run --journal`, in
   the evidence library and the verifier, with refusal tests.
2. **Runner and development platform**, implemented. Planning, contexts, the
   development platform, and the SQL `retry` driver against native processes.
3. **Docker platform.** The image, lab, provisioning and journal are implemented.
   Run the first SQL `retry` executions on Docker and retain their `check-run` results.
4. **SQL and KV.** The remaining SQL `retry` cells, then KV under `retry`, then
   both under `leader`. The voter application and both provisioning platforms
   can select a KV target. The identified stateless text write has its own
   Native and Axum retry cells. All 16 development deployments and their 32
   cells passed against real RustFS. The `kv-binding` driver runs ordinary
   puts, typed and bulk reads, cursor continuation and deletes on all three
   public binding paths. It checks bytes, metadata, expiry and state through
   another voter. For the SDK fault it loses the outer command reply and
   replays that command's original receipt. The two stateless faults use
   the identified text write. Each cell records its own lost reply and the
   verifier matches the reconciliation to that operation's identity.
   Revision conditions belong to the separate `kv-operator-revisions` admin
   entry. Its managed leader driver uses the signed node entrance to check
   create-if-absent, foreign and malformed conditions and all three
   expiration modes. At occupancy two it uses a revision from a second
   enrolled KV cell with the same counter. It loses a successful conditional
   edit reply and checks the exact revision, value, metadata and absolute
   expiry before the kill and after the replacement's retained restart.
   The leader driver uses the opt-in signed edit identity for the large value.
   The original request must return the retained receipt, and changed input
   under that identity must conflict. The old condition on the ordinary edit
   route must also conflict, and a fresh condition must advance the revision
   once. The admin `retry` driver drops the signed edit's successful reply
   through one voter, reads the committed value through a second and replays
   through the third. It checks the original external bytes and TTL, refuses
   changed input under the same identity, and verifies that the original edit
   advanced the revision once. The verifier binds the signed history, client
   and sequence to the reconciled revision and checks the ordered fault
   observations and matching ledger. The remaining constrained leader and
   retry profiles need runs. The verifier rejects
   unresolved retry ledger rows and accepts a proven interruption with a
   matching checkpoint count and state in a Raft `leader` ledger. The SQL
   retry driver stops resending after an interruption under the original identity.
   The development platform can reserve an additional managed host, boot it
   after the first groups form and admit its capacity separately. The managed
   fixture drives the fleet reservation and reconciliation APIs with a
   caller-retained request. A RustFS development drill confirmed that the
   joining voter held both groups and could replay the original KV receipt
   after a retained restart. The managed SQL and KV `leader` driver uses the
   exact case 14 command. It aligns every group leader on the slot to kill,
   loses each public path's successful reply, verifies the original effects and
   observes read and write refusal with one voter. Both platforms kill the
   second voter, restart it on its retained disk and wait for catch-up before
   admitting the standby through the public fleet APIs. The
   joined voter proves both memberships before and after its retained restart.
   The original SQL writes and KV puts reconcile through that voter, and SQL
   resumes the original session bookmark. Constrained Docker runs, unmanaged
   replacement, and the remaining `leader` entries still need qualification.
   The identified KV entry also selects the managed leader driver for
   Native HTTP and Axum, sharing the same standby, membership proofs and
   retained restart. Its first constrained run still needs evidence.
5. **Remaining scenarios and families**, as their CG-17 packages land.
   The Queue voter provisions the SDK probe, source broker and dead-letter
   broker as separate RF3 namespaces. The broker schemas bind the consumer
   and the storage-only destination to their respective deployments. The
   application exposes producer sends, batches and metrics through SDK,
   Native HTTP and Axum. The case 4 retry driver checks delayed visibility,
   partial settlement, batch retries, retired callback handles and normal
   delivery to the DLQ. It loses a test client's successful transfer reply
   and uses the original transfer ID to reconcile against the independent
   destination. Its owner-loss step holds a partially settled batch on the
   killed leader and checks redelivery under the next lease generation. The
   case 14 driver runs the same Queue workload under the managed leader
   schedule across the probe, source and dead-letter groups. It loses each
   path's transfer reply at the leader and holds the batch there across the
   kill. A minority must refuse a transfer and a backlog read. The joined
   voter must serve the settlement, and the lost transfers reconcile through
   it. Constrained runs, lost replies during broker-owned transfer and the
   full receipt-retention schedule remain open.
