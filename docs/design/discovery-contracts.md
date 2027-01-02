<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Discovery contracts for Fleet and Multi-Raft

Purpose: Define the records, checks and failure behavior that let a shared resolver connect to a current service or storage peer.

Status: **Proposed** · [Shared discovery](shared-discovery.md) · [Implementation and acceptance tests](https://github.com/crabbuild/cellar/issues/607)

## Runtime boundary

```text
configured grant → admission → publication → availability
                     │              │             │
                     └──────────────┴─────────────┘
                                    ↓
Foca hint → refresh queue → authority read → authenticated connection
                                    ↑
                         periodic or direct lookup
```

Keep decisions in `cellule-logic`. The actor owns lifecycle state. The execution domain
supplies clocks, randomness, storage and tasks. Tag completions with scope, operation
and generation. Discard late dials. Reconcile late writes by receipt.

The [SDK](../../crates/cellule/sdk.rs) exposes scoped selection, connections and watches.
Keep grants and storage routes with the [host](../../crates/cellule/durability/raft/hosting.rs).
[Worker and generated RPC bindings](../../crates/cellule/discovery/bindings/mod.rs) can use ordinary Fleet leases alone. [Managed service groups](../../crates/cellule/application/rpc/discovery/group.rs) share one boot and publish readiness independently.

The [owner](../../crates/cellule/discovery/runtime.rs) pins scope and partition, rejecting late exchanges after roster changes.
[Managed discovery](../../crates/cellule/durability/raft/discovery/managed.rs) projects snapshots and verified deltas.
[Fleet](../../crates/cellule/durability/raft/discovery/leases/directory.rs) checks wall and monotonic lease deadlines. Targeted resolution runs independently.

## Records and ownership

Scope every key by deployment, fleet incarnation, authority kind and authority
ID. Preserve Fleet node names and Raft node IDs as distinct types. A caller
crossing scopes needs explicit permission and a separate authority read.
Never substitute another scope's records on failure.

| Record and key within scope | Required values | Writer and condition |
| --- | --- | --- |
| Admission by node | Boot, process, roles, permitted names, credential references, home partition, grant epoch | Enrollment authority checks workload, allowed endpoints, quotas and predecessor |
| Instance by namespace, service and stable instance ID | Node, boot, process, publication generation, application address and identity policy, protocol range, capability digest, locality | Authorized publisher replaces only the exact previous binding |
| Availability by instance and publication generation | Boot, state, increasing sequence, issue time and expiry | Current publisher renews before expiry under the same grant |
| Gossip binding by node and boot | Process, partition epoch, gossip generation, address and TLS pin | Authority adapter verifies the current boot and preceding generation |
| Name index by namespace, service and page | Candidate IDs, source revisions and coverage cursor | Rebuild from committed records. Each candidate needs direct verification |
| Receipt by operation ID | Principal, request digest, step, predecessor, outcome and applied revision | Mutating authority commits with the step and fences old IDs after the retry horizon |

A process restart replaces process identity even at the same address.
A gossip renewal changes only its generation. A credential replacement
advances its credential epoch. Keep application, storage and gossip identity
checks independent. A service-only identity in the proposed registry needs
no disk grant. The [existing catalog backend](multi-raft/service-listeners.md)
still requires its reservation.

## Join, replace and recover

Persist local intent before each externally visible mutation. Derive distinct
step IDs from the join operation and step. Serialize retries for one instance.
On a lost reply, read the receipt, compare principal and digest, then read
current authority. A successful old receipt cannot reactivate a replaced boot.

| Transition | Required check or recovery |
| --- | --- |
| Configured to admitted | Authenticate the workload, bind sockets, preflight credentials and reserve claims. Reject unauthorized roles before allocation |
| Admitted to starting | Sync the local lifecycle record. Publish against the admitted boot. Read back the exact binding |
| Starting to ready | Require application readiness and an authenticated reachability check. Gossip convergence is independent |
| Ready to draining | Refuse new assignments, bound in-flight completion and run the owning durability mode's handoff if applicable |
| Draining to withdrawn | Invalidate routes, withdraw the exact boot, cancel dials and join tasks. Leave a recoverable intent for unresolved writes |
| Expired or superseded | Stop selection and reject delayed renewals. Require fresh admission for a replacement. Retain permanent identity claims |
| Defunct gossip instance | Retire timers and pending traffic. Respect disruption holds and renewal budgets. Read back the committed successor before rejoining |

Compute remaining validity from authority time, clock uncertainty and the
start of the verification read. Use a monotonic local deadline. Refuse
new use when uncertainty consumes the remaining validity. Stagger renewal
around one third of the configured lifetime as an initial policy. Never
extend a lease or cached authorization on a failed read.

Use the [existing trust and renewal limits](multi-raft/discovery-operations.md).
The five-second discovery ceiling cannot extend a shorter validity window.
When trust expires, stop gossip traffic. Keep targeted reads subject to
their own proofs. An authoritative denial invalidates the affected route
immediately. Preserve independent storage fencing on local boot loss.

## Resolve, authenticate and reuse

Group concurrent application reads by scope, permissions, key, phase and invalidation epoch.
Bound waiters, bytes and queue time. Cancel work when the last waiter leaves.
Keep lease and storage safety readers independent of application traffic.

| Input | Reuse rule |
| --- | --- |
| Foca event | Coalesce by active dependency. An ordinary probe uses local addresses. Never issue a GET per rumor or scan the bucket |
| Immutable page | Shared service reads retain up to 128 [index pages](../../crates/cellule/durability/raft/fleet_catalog/index.rs) per verified head and execution domain. Recheck digest, type and path on every use. Reject mixed roots, regressions and missing pages |
| Certificate denials | Reuse one verified [list](../../crates/cellule/durability/raft/fleet_catalog/revocation.rs) by catalog, execution domain and digest. Check the authenticated caller leaf against the server admission cut. A changed digest requires a verified replacement |
| Mutable pin, head or availability without a grant | Group waiters before starting the read. A caller whose verification point falls after dispatch needs the next read. Charge each original deadline |
| Named candidate | In `Configured` or `Granted`, a cursor may suggest a boot. Check the full name index digest in the exact pre-dial cut. Refresh changed pages before TLS. Never reuse authority across credential, policy or process changes |
| Denial or replacement | Advance the invalidation epoch, purge affected routes and reject late results. Never pool across a credential or process change |

- Verify before dialing, after the challenge and on the server. Keep the earliest expiry.
- Start the [named cursor](../../crates/cellule/durability/raft/fleet_catalog/service_names.rs) at the observer's index position or a random seek key for standalone callers. Only verified catalog entries are eligible.
- For stable signed batches, upgrade all writers, then call [open_service_read_grants](../../crates/cellule/durability/raft/fleet_catalog/service_grants.rs) with a fresh request. Set shared readers to `Granted`.
- An open gate protects authority for two seconds from read start. A carried pulse needs the identical signed original, version and clock samples. Failed refreshes refuse admission.
- Before changing a binding, denial, issuer policy or grant, close the gate by CAS and drain for 3,001 ms including clock uncertainty. Budget for this delay on every retry. Keep gate objects with the catalog.
- A closed gate restores fresh reads after outstanding grants expire. Reconcile uncertain writes before rearming. Use `Direct` to bypass grants immediately on a reader.
- An explicitly trusted [read relay](multi-raft/service-read-relay.md) may verify signed batches for client resolve and confirm. Preserve the earlier wall expiry and charge the full round trip. Providers still verify admission independently.

Batch only service heartbeats. The current
[per-node path](../../crates/cellule/durability/raft/fleet_catalog/service_availability.rs)
also requires bounded clocks and commit timestamps. Refuse timed admission
without them. Pin one format, shard and policy epoch per boot. Cutover
and rollback require a fresh boot. Never accept two availability sources.

1. Stagger 32 shards independently of gossip partitions. Start with 64
   rows and 64 KiB per shard. Check both bounds before admission. Give
   each owner a slot near the five-second cadence. Bound queueing by its
   remaining renewal budget.
2. Send authenticated renewals directly to the designated writer, including
   with Foca off. Verify the publisher's signature over scope, shard, policy,
   operation ID, node, boot, process, sequence, issue time, predecessor digest and expiry.
   Reject stale grants, gaps and duplicate sequences with different bodies.
3. Use [conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)
   per shard. Fence takeover with a higher writer epoch. Compare ETags
   and increment revisions. Only exact, live successors may reuse the
   writer’s last readback once for If-Match. A losing writer stops.
   Never assume cross-key atomicity.
4. Read back each operation, digest and committed version before confirming
   renewal. Resolve lost replies by receipt. For unchanged rows verify the
   original version, timestamp and expiry. Never refresh a row from a later
   batch timestamp. Missing evidence blocks use.
5. Require [versioned reads](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)
   and qualified commit timestamps. Retain original
   versions through all validity and retry windows. Apply the existing
   [clock checks](../../crates/cellule-logic/service_availability.rs) per row,
   including after takeover. A late commit cannot restore an expired boot.

Keep the 15-second lifetime, 500 ms clock bound and one-second timestamp
precision requirement. Verify exact publication, grant and denials around
the availability read. Retry changed authority within the same deadline.
Foca, the batch writer and successful RPCs cannot extend a lease.

The application requests a namespace, service, protocol range, capabilities,
locality preference and deadline. Return an authenticated connection or a
typed failure. A metadata lookup may explain a route but cannot authorize
a session. A watch reports changed instance IDs and a revision cursor.

For a service name, read bounded candidate pages. Verify current grants,
availability and capabilities before applying locality preferences. Rotate
equal choices. For an exact peer, bypass the name index. Share concurrent
reads only for compatible authorization contexts. All attempts share the
caller's original deadline and a bounded retry budget.

1. Capture the local invalidation epoch. Read current authority and record
   the proof's revision, validity and binding. Reject an obsolete grant
   even if a delayed publication committed.
2. Connect using the owning protocol. Bind a fresh challenge to the
   authenticated channel, service and process. Check the negotiated
   protocol, expected peer, readiness and capability digest.
3. Recheck the epoch and deadlines before handing out the connection.
   Serialize pool insertion with invalidation. Discard obsolete completions.
   Supersession cancels matching dials and closes or drains affected sessions
   under their original protocol.
4. At checkout check the earliest grant, lease, trust, route and credential
   deadline. Reapply the caller's own ownership, membership and activation
   checks at use. A lost mutation response remains ambiguous.

Key pools by scope, caller permissions, role, service, instance, node, boot, process, binding generation, endpoint, protocol and credential epoch. Keep application sessions separate from storage sessions.

| Result | Behavior |
| --- | --- |
| Verified absence | Return `NotFound` and briefly cache only with complete coverage of the requested key or name |
| All verified candidates unready | Return `NoReadyInstance` and wait for change or deadline |
| Missing page, stale index with unknown coverage or authority outage | Return `AuthorityUnavailable`. An empty partial scan cannot prove absence |
| Replaced, expired, denied or incompatible | Distinguish `Superseded`, `Expired`, `Unauthorized` and `IncompatibleProtocol`. Refuse the affected route |
| Capacity exhausted or write outcome unknown | Return `Overloaded` for bounded admission failure or `Unconfirmed` for an unresolved write. Reconcile the latter by ID |

Coalesce hints by scope, service and node. Bound watches and track a revision cursor. On overflow or a missed predecessor, signal resynchronization and read a fresh snapshot. Refresh cross-partition dependencies independently and recheck failed dials with gossip disabled.

## Integrate the durability modes

### Fleet

Pass [FleetLeaseDiscovery](../../crates/cellule/durability/raft/discovery/leases/mod.rs) to [`Node::start_with_lease_discovery`](../../crates/cellule/node/embedded.rs). Use distinct TLS leaves and up to 1,024 listeners per partition.
The [lease writer](../../crates/cellule/fleet/ownership.rs) confirms the binding and generation before serving. The sample suggests names.
A point read binds lineage, key, endpoint and protocol. Only a fresh [signed lease](../../crates/cellule/fleet/peer/lease.rs) extends that binding.

| Operation | Contract |
| --- | --- |
| Inspect | Check `lease_discovery_status()` separately from readiness. Listener failure preserves [lease I/O](../../crates/cellule/fleet/lease_runtime.rs), [follower selection](../../crates/cellule/durability/log/recruitment.rs) and exact-process authentication |
| Stage one leaf | Pass `published_session()` to [`rotate_at(session, unix_ms, options)`](../../crates/cellule/durability/raft/discovery/leases/rotation.rs). Zero activates immediately. Keep roots, mode and endpoints fixed. The socket stays bound through TLS preflight and lease confirmation |
| Reconcile | Check the returned nonce in the lease. On a peer, `last_inbound_session()` identifies the last accepted sender while still observed. Caller cancellation leaves the change staged. Rejoin or restart discards pending changes. Update startup credentials separately |
| Replace or disable | `set_lease_discovery(Some(next))` preflights credentials and joins the old listener before rebinding. Pass `None` for targeted reads. The next lease renewal withdraws the binding |

[Fleet bindings](../../examples/team-services/fleet.rs) start with eight roots. A full page freezes at 64 rows or 64 KiB. Writers create two children before switching readers to them. Selection checks up to 24 pages and attempts eight dials. Both sides [verify](../../crates/cellule/discovery/bindings/wire.rs) the signed row, channel and leases before dispatch.

### Multi-Raft

Feed verified changes into the [targeted directory](../../crates/cellule/durability/raft/group_host/directory.rs).
Keep its independent safety poll, current boot checks, storage pin and
published process verification. A gossip observation cannot create a peer
pool, enroll a host or establish leadership. Only a committed group transition
can change voters.

Preserve the 250 ms managed poll and five-second trust ceiling. When S3
is unavailable, block actions missing fresh evidence. On local supersession
fence immediately. Existing groups retain their lease, log and durability
limits. Require both majorities in joint consensus. Never downgrade a
quorum write or treat a service heartbeat as a voter acknowledgement.

### Recovery

Service churn must preserve direct probes, witnesses and
repair capacity. Isolate a renewal from the control revision only after
proving unchanged authority. A changed witness, denial, hold, isolation state
or storage boot invalidates affected evidence. Enforce the
[terminal proof window](multi-raft/fleet-control.md#finish-removal-with-fresh-evidence)
at commit, including after controller failover.

## Example of interrupted replacement

A new process replaces an inventory instance. The conditional write succeeds
but the response is lost. The previous process sends a late heartbeat and a
client finishes dialing the old listener.

- The provisioner reads the replacement receipt and confirms that the new
  binding is still current before starting it. A fresh operation ID would
  risk a second replacement.
- The old heartbeat names the previous boot and publication generation.
  Even if stored separately, it cannot make the current instance ready.
- The client rejects the obsolete result when it rechecks the binding.
  Reusing the address cannot preserve the old pool. A different ready
  instance can serve a new request, subject to its own proof.

## Roll out safely

- Start with direct resolution. Compare proposed results in shadow mode,
  then observe gossip before enabling hints in one scope. Roll back to
  targeted reads without resetting leases, epochs or group configuration.
- Stage overlapping trust anchors. Verify adoption by service and storage
  participants, prove possession of each replacement leaf and rotate in
  waves. Retire the old anchor only after verified adoption. A denial takes
  precedence over overlap.
- Expose the failing check, proof age, last receipt, next retry and blocked
  groups through paged administrative views. Restrict endpoints and lifecycle
  mutations by scope. Keep identities out of aggregate metric labels.
- Compare join latency, local convergence, remote resolution, retries,
  handshake failures, watch backlog, store traffic and repair age under
  equivalent faults. Report startup and steady state separately.
