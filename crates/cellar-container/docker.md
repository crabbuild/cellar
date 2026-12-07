<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Bounded Docker execution through the controller

Purpose: Define physical process ownership for the shared-group native Container adapter.

`controller::docker::DockerBackend` implements the existing
`ExecutionControllerBackend` contract against an explicitly selected private
Linux Engine socket. Install a trusted scaffold image by immutable local
`sha256:` ID before starting the service. The backend never pulls an image or
selects an ambient Engine. CPU, memory, swap and process limits are explicit.

The container root is read-only and runs only the fixed `/bin/sleep` scaffold
with a fixed environment. Application commands run through bounded
`Container::exec_output`, the named controller provider or an interactive
`Container::exec` session. Their environment is applied to the admitted
command, never to the scaffold. A separately labeled volume at `/workspace`
survives ownership fencing and retained backend restart. Custom root
entrypoints, Internet access and inactivity timers remain outside this
profile. Outbound interception is an opt-in policy. The named provider does
not advertise session operations.

Interactive execs follow the
[shared-group container session design](../../docs/design/multi-raft/cell-groups/container-sessions.md#increment-1-interactive-exec).
Opening is one receipted `Execute` operation; later stream calls are
receipt-free and checked against the opening claim. A custody task per session
owns its Engine stream until the opening deadline, retaining at most
`max_body_bytes` of unread output per stream, and `max_sessions` bounds live
sessions per binding. A higher claim closes and joins the old invocation's
custody. Deletion, replacement, history revocation and backend shutdown also
stop and join the process namespace. Signals need the PID that the native
shell handshake verifies, so an image without `/bin/sh` refuses them.

Ports follow [increment 2](../../docs/design/multi-raft/cell-groups/container-sessions.md#increment-2-ports)
through a relay inside the container's network namespace: `/bin/busybox nc` to
`127.0.0.1` on the granted port, carried on the backend's own exec stream.
`wait_ready` reads the socket tables and `fetch` returns a receipted HTTP
response, including redirects. `connect` and `connect_websocket` open
invocation-owned relays. The TCP opening waits for the relay to confirm the
connection. `upgrade_websocket` gives the released WebSocket owner a leased
byte relay scoped to the binding generation. Each opening has one receipt.
The invocation or the lease owner sequences writes through the controller.
The Docker backend joins the exact relay exec when custody ends. It verifies
the namespace PID and a private exec marker before ending a relay whose peer
kept the connection open. The scaffold needs `/bin/busybox` for port calls and
`/bin/sh` for relay custody.

Every higher execution claim first persists an inactive high-water mark and
joins old invocation sessions and started Engine I/O. If the running binding
record is unchanged, its container and application processes retain their PIDs.
When the binding changes or the provider reopens, the provider also stops and
joins the old namespace, including detached children, and rescans for a Create
that completed during revocation. Only the fixed scaffold may restart before
the new claim becomes active. Each physical call checks the exact original
deadline, claim, immutable Engine resource ID and generation/owner labels.
Admission captures a monotonic deadline once, so a wall-clock rollback cannot
extend it.

Physical operations and their original outcomes live in an independent,
checksummed, synced journal with exclusive ownership. The job keeps its journal
and admission after an RPC is cancelled. Deadline expiry stops old processes
and joins the original I/O before releasing the job. A lost reply can be
reconciled from its exact retained outcome. Unknown create, command or write
outcomes are never inferred from a missing response or replayed. Missing,
corrupt, incompatible or ambiguous mutation state refuses reopening.
Reads observe the last synced snapshot while a separate writer serializes
replacement. Unproven updates stay private. A failed persistence barrier or
panicked writer refuses subsequent reads and queued writes on that live owner.

An expired controller submission may have been cancelled before reaching this
backend. Reconciliation serializes with physical admission and checks the exact
current fence and original history. If the original operation is absent, it
syncs an immutable `ExpiredBeforeSubmission` receipt before returning that
proof. Delayed delivery and retained restart must encounter the same receipt.
A live absent request remains uncertain. Any existing physical operation keeps
its original outcome, including unknown state; container absence or expiry
cannot turn it into a refusal or authorize replay.
Existing receipt reads remain concurrent with physical admission and fencing;
only sealing absence takes that admission lock and syncs a new record.

Submission reservations, absence seals and process-fence transitions serialize
for each cell/binding. Another binding can progress while an old process tree
is stopped and joined. Shutdown and history revocation exclude all bindings.
A queued revocation rechecks closed admission before changing its durable fence
or entering the Engine.

Backend shutdown closes admission and attempts process termination, job joining
and a final process scan even if journal deactivation or an earlier cleanup
step fails. A storage failure is still returned after these attempts; successful
process termination does not acknowledge a failed durable transition. Stores,
original outcomes and workspace volumes remain retained.

## Checkpointed workspace volumes

Docker's `local` driver supports only recovery of a retained volume: deleting
and recreating a volume reproduces its name, driver, labels and mountpoint,
and any container can mount it while the controller is offline. Setting
`DockerOptions::custody` serves `/workspace` through an independent custody
authority, [`controller::volume`](controller/volume/mod.rs), instead.

The authority runs as its own process with a private journal and volume root.
It serves Docker's volume plugin protocol and a private control socket that
the backend pins to the authority's identity, driver and mount profile, all of
which are part of the backend's configuration digest.

- Each instance has a random 32-byte identity that is never reused. The
  identity is recorded in the authority's journal and in a marker outside the
  mount.
- The backend journals the instance under its Start operation before Docker
  can name it. Each later use checks that the authority's live instance is the
  recorded one and that its storage verifies.
- Docker asks every volume driver about a name it does not store and keeps a
  volume that a driver reports, without the backend's labels. Its create then
  returns that volume without calling the driver. The authority therefore
  reports a name to Docker's lookups only after the backend presents it, once
  Docker has created the name through the driver under the Start's token. A
  restored or interrupted instance stays invisible to Docker until then.
- Docker also looks a stored name up through the driver before it removes it,
  and a failed lookup drops Docker's record and refuses the removal. Deletion
  retires the instance first, so the authority keeps reporting a presented
  name, with or without an instance, until Docker removes it through the
  driver.
- Docker attaches the volume only by consuming a single-use lease that the
  backend arms for one scaffold start. Attachments therefore refuse while the
  controller is offline, and the authority journals every refusal.
- Docker's own create and remove calls cannot make or discard an instance,
  and Docker names an instance only under its original create's token.

Checkpoint and restore are typed operator operations, not provider
operations. Each journals a hold under its original operation ID before any
physical effect, and every provider effect of the binding refuses until the
operation settles, across restarts and owner changes.

1. `checkpoint_volume` stops and joins the binding's sessions and scaffold. The
   authority then closes write admission and seals once the engine's
   attachments have drained. It captures the sealed bytes into a
   content-addressed manifest and keeps admission closed. Retrying the same
   request returns the same receipt; reusing the ID with different bytes
   refuses.
2. `release_volume` reopens admission once the cell archive cut retains the
   manifest. `abandon_volume_checkpoint` reopens it after the cell excluded
   publication. The scaffold restarts with the binding's next process
   operation.
3. `restore_volume` reserves a fresh instance for a binding before its first
   start, then installs and verifies the selected manifest in isolation. The
   request names the manifest, the checkpoint operation and the source scope
   from the checkpoint receipt. The binding's Start refuses with
   `RecoveryPending` until `activate_restored_volume` opens the instance once
   the fresh binding is committed; the Start then attaches it.
   `abandon_volume_restore` discards an instance that was never activated,
   and its operation refuses from then on.

A fresh incarnation of the same cell needs the controller's history recovery
first, so these operations restore into another cell's fresh binding today.

The backend tests drive the real authority through a fake Engine that
forwards volume and container calls to the plugin socket and, like Docker,
looks a volume up through the driver before it creates or removes the
volume. The
`docker_custody_volume_excludes_offline_writers_and_restores_checkpoints`
case in `native_cell_groups_docker` runs the same authority against a real
Engine, which discovers it through a plugin spec file in
`CELLAR_DOCKER_CUSTODY_PLUGINS`. The case runs as root, because the authority
owns each fresh mount for the scaffold's user. The Engine keeps a legacy
plugin it has used registered until the daemon restarts, so once the case
stops its authority, volume lookups on that Engine wait on the absent socket.
Run the case last on a shared Engine, or restart the daemon after it.

Binding the manifest to the exact cell archive cut (the archive hold, the
catalog winner and the payload-catalog upload holds) and the managed Sandbox
recovery into a fresh history remain open; see the
[provider-volume design](../../docs/design/multi-raft/cell-groups/provider-volume-recovery.md#implementation-status).

Keep both controller and backend stores outside voter disks. Reopen with the
same options and original controller ID; do not create replacement stores to
clear uncertainty. A changed Engine identity refuses admission. Fresh cell
incarnations additionally require the host's `DockerHistoryFence` authority to
independently establish permanent old-host revocation, including prevention of
restart. Local process termination is insufficient. Pending or failed history
fencing leaves both histories blocked.

Register the backend with `ExecutionController`, then pass its
`ControllerProvider` into `NativeContainerAdapter` and
`RaftClass::container_adapter`. Use the same explicit body/deadline policy in
the backend, controller and class. Use the existing authenticated controller
endpoint when the service is outside the voter process. Private Engine access
must remain exclusive to that service.

To enable the shared native `intercept_*` methods, set
`DockerOptions.outbound` to a `DockerOutboundOptions` policy. Install the
egress helper image by immutable local ID. Set the helper executable and
`nft` paths inside that image, its resolver address and whether to intercept
HTTPS. The Docker Engine must support `runc`, network namespace sharing and
the helper's `NET_ADMIN` capability. With remote custody, configure the
node's `RemoteController::new_with_docker_outbound` with the same Docker
policy. The helper and proxy handle traffic for the exact active claim. An
HTTPS application uses the public CA file named by `CELLAR_EGRESS_CA` to
verify the proxy. Reopen with the original policy to preserve the backend
identity. See the [outbound session contract](../../docs/design/multi-raft/cell-groups/container-sessions.md#outbound-interception).

Quorum protects the cell's SQLite state and source admission. The workspace
retains the provider's separate storage, disk-capacity and recovery contract;
it is not automatically replicated to three voters or archived to S3. Normal
`SandboxCatalog` uses explicit shared-group parent and execution classes. Declare
`sandbox_catalog()` on the parent and install this adapter before selecting
`sandbox_execution()` on a dedicated child class. Register the child through
`Registry::raft_class`; declare its namespace and binding with an explicit
minimum durability. Ordinary RPC/fetch cannot invoke the execution class.

Each named generation gets its own deterministic child identity. Private calls
bind the source history, parent nonce, generation, target name and immutable
execution policy. Both namespaces prove their own minimum before effects or
results. Changed or missing history pins refuse admission. This does not yet
provide managed fresh-history Sandbox recovery.

High-level shared `SandboxCatalog::start_child` proves its reservation and exact
child-call intent before target I/O. After verifying the durable child receipt,
it stages Ready together with private binding completion. The next gated source
effect, explicit checkpoint or final command output proves that source metadata;
an unavailable final S3 proof still refuses public success. Explicit
`reserve`/`confirm_ready` calls and Fleet retain their separately awaited
checkpoints. Receipt-only recovery must preserve the original allocation without
replaying the callback or provider Create.

Parent cleanup runs bounded shared work independently of business construction.
It retains exact deletion identities and confirmation debt until a mandatory
source proof covers the terminal parent revision. Cleanup retains the strongest
requested minimum across the parent lifetime, including explicit S3 requests
in Quorum-default namespaces. Discovery projects that minimum; stale Quorum
work refuses before claiming the wake or reserving an allocation. A Quorum
terminal confirmation cannot settle a newly strengthened S3 obligation.

Shared cleanup retry uses the exact current native-work lease. Reason,
generation, attempt, due time and claimed state must match, and the lease must
remain unexpired before installing a successor wake. The allocation retry and
successor are written atomically; completing the old claim cannot clear the new
generation. A short lease does not inherit a fixed 30-second delay, and a long
lease cannot admit its successor early. Retrying discovery grants no permission
to replay an unknown physical operation or bypass an input/output proof.

Retained child/parent
tombstones prevent delayed Start from reopening retired generations. Immutable
`QueryContext::sandbox_parent`, `sandbox_allocation` and
`sandbox_cleanup_pending` observe that state without constructing a business
cell. Shared `request_erasure` remains refused; physical namespace erasure and
identity/receipt garbage collection require their separate managed protocol.

The opt-in `native-docker` qualification suite includes a physical backend
restart/fence case, a journal-failure shutdown case and public native RF3 recovery and archive-refusal drivers
against real RustFS. See the [runner instructions](../../tools/multi-raft/README.md)
and [CG-17 progress](../../docs/design/multi-raft/cell-groups/progress.md) for
executed results and scope. Implementation and type checking alone are not a
passing qualification.
