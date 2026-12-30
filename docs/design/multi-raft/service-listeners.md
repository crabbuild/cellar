<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Service-only Foca listeners

Purpose: Let provisioned applications discover one another without becoming storage hosts.

Status: **Experimental** · [Managed Foca](gossip-discovery.md) · [Partition sizing](discovery-scale.md)

One Raft fleet catalog can serve managed storage hosts and service-only
listeners. Both roles share authenticated local Foca exchanges. Only managed
hosts appear in the storage trust roster or qualify for recovery probes.
Ordinary lease-based fleets still use their existing directory.

```text
provisioner → reservation → bind and publish → local Foca listener
                                   │                    │
                                   ↓                    ↓
                      targeted lookup by node ID ← refresh hint
                                   │
                                   ↓
                    application identity and readiness check
```

## Publish and run

Authenticate the workload and [reserve its identity](discovery-scale.md#stage-identities-before-managed-admission).
Choose separate application and discovery addresses. Give each service
boot its own dual-role TLS leaf valid for the reserved server name. The
discovery endpoint may be advertised through a different address from
the local bind address. The optional application listener requires its
exact bound address.

```rust
use cellule::raft::hosting::{
    FleetDiscoveryListener, FleetServiceJournal, FleetServiceRegistration,
};

let journal = FleetServiceJournal::open(&catalog, node, directory).await?;
let mut request = new_process_request();
request.expected_revision = catalog.read(timeout).await?.revision();

let registration = FleetServiceRegistration {
    reservation,
    process,
    address: application_address,
    replaces: None,
};
let owner = FleetDiscoveryListener::for_durable_registration(
    journal, request, registration, options,
)?;
owner.run_bound(socket, stop).await?;
```

1. Open a dedicated absolute directory on trusted persistent node storage.
   Use the same directory and a single writer for each reserved node.
   After recovery, issue a fresh process identity, leaf and request.
   The request ID becomes the boot ID.
2. Keep the socket bound until startup, or use `run(stop)` to bind the
   configured port. Both paths check the socket before publication.
   A fresh invocation rejects a stale revision, even on a journal hit.
3. Signal the watch channel and await the result before closing the
   execution domain. The [listener lifecycle](../../../crates/cellule/durability/raft/fleet_catalog/service_lifecycle.rs)
   allows eight seconds each for publication and withdrawal. After a
   confirmed publication, stop or failure triggers withdrawal of that
   exact boot. A replacement survives.

The [local journal](../../../crates/cellule/durability/raft/fleet_catalog/service_journal.rs)
locks the directory and syncs the exact catalog mutation before publication.
It stores public endpoint data and fingerprints. Private keys stay outside it.
Use a filesystem with exclusive file locks, atomic rename and durable file
and directory sync. The catalog time budgets cannot bound a stalled disk.

Cancellation skips shutdown. Reopen the journal before preparing a new request.

- If the original write could still win, recovery competes for that revision
  with a catalog entry that leaves all bindings intact.
- Once the revision advances, recovery checks the original receipt and
  digest. It withdraws only a committed boot that still matches.
- Retry a failed open with the same directory. Stop on a damaged journal
  or identity mismatch. Never delete, restore or share the directory to
  bypass a failure.

Use `for_registration` when the provisioner already persists and reconciles
the request. To own withdrawal too, call `publish_discovery_service` and
attach with `FleetDiscoveryListener::new`.

Startup rechecks an expired catalog read after certificate verification.
Only a fresh cut with the identical service binding can open traffic.
With listener-owned publication, each generation accepts authenticated traffic
immediately and waits 500–750 ms before announcing itself. This
gives peers one normal polling interval to learn the binding. Each peer
still needs its own verified catalog read.

During rejoin backoff the listener still checks trust every 500 ms. A
revocation stops the owner even while its generation write is delayed.
Gossip resumes only after the listener verifies its committed successor.

Congested listeners retry cold joins one seed at a time with randomized
delays of five to eight seconds. The [probe profile](fleet-scale.md)
accounts for staged reservations. The trust deadline stays at five seconds.

## Resolve a dependency

For a single authenticated assignment, provision a separate application
CA policy and distinct `FleetServiceCredentials` for each server boot and
caller. Pass only the intended peer roots to each side. The server accepts
clients signed by those roots. Keep authorization of individual operations
inside the application.

```rust
use cellule::raft::hosting::{FleetServiceApplication, FleetServiceResolver};

let application = FleetServiceApplication::new(
    application_socket, server_credentials, protocol, readiness_rx,
    max_assignments, drain_timeout, handle_assignment,
)?;
let owner = owner.with_application(application)?;
owner.run_bound(discovery_socket, stop).await?;
```

Bind the application socket before registration. The
[server](../../../crates/cellule/durability/raft/discovery/application/server.rs)
checks the reserved server name and registers the application leaf and
gossip leaf as distinct permanent claims in the same catalog commit.
Use a fresh leaf of each kind on replacement.

- Set the readiness watch to true after the application can serve the
  configured protocol. False or sender closure refuses new assignments.
- Keep the handler nonblocking and own all work in its returned future.
  Graceful stop drops pending handshakes and closes the accept socket.
  Admitted handlers have a shared drain deadline of 1 ms to 60 seconds.
  Timeout cancels them and reports an error after attempting withdrawal.
- Revocation, supersession or listener failure can cancel active work
  immediately. Keep the normal durability and ambiguous-outcome checks.

Give the calling application a scoped `cellule::sdk::FleetServiceResolver`.
Configure the same nonzero protocol number on both sides. The host creates
one resolver per dependency. Its clones share the dial limit.

```rust
let inventory = FleetServiceResolver::new(
    &catalog, node, protocol, capability_digest, caller_credentials, max_dials,
)?;
let connection = inventory.connect(timeout).await?;
```

The [client](../../../crates/cellule/durability/raft/discovery/application/client.rs)
reads the exact node, verifies the application TLS leaf and checks the
challenge, scope, node, boot, process, capability and protocol on that
connection. Both sides reread authority before dispatch. A gossip generation
change alone preserves an assignment. The client needs no gossip listener.

| Boundary | Behavior |
| --- | --- |
| Dial | One deadline of 1 ms to 5 seconds. A missing publication returns `NotFound`. A metadata-only endpoint lacks this protocol |
| Capacity | Up to 32 pending handshakes per server. An unready service returns `NotReady`. Saturated dial or assignment limits return `Overloaded` |
| Use | One assignment per stream. Do not pool it or use it for storage. Reconnect for the next assignment. The caller owns request timeouts |
| Failure | Discard failed dials. Never infer the outcome of an application write from a dropped stream |

Call `with_shared_reads()` on a resolver or application to group concurrent
checks for one credential and phase. The 1 ms collection window counts
against the original deadline. Later checks always dispatch a new read.

For other application protocols, `catalog.resolve_service(node, timeout)`
returns metadata for one revision. Authenticate the application and
readiness separately. Treat `owner.next_refresh()` as a hint.

## Check availability after a crash

Read `catalog.service_status(node, timeout)`. It checks a
[heartbeat](../../../crates/cellule/durability/raft/fleet_catalog/service_availability.rs)
against the current publication and denials. Absence means no publication.
Read errors leave availability unknown.

| State | Meaning |
| --- | --- |
| `Unconfirmed` | No heartbeat for this boot and process. Includes externally managed listeners attached with `new` |
| `Live` | The listener confirmed a sequence in the current window. Check application readiness on the authenticated connection |
| `Expired` | The window closed or the timing checks failed. Refuse new assignments and recover with a fresh boot |

Listener-owned registration confirms the first heartbeat before serving.
Individual renewals run every four to six seconds within a 15-second lifetime, including
during Foca rejoin. A lost response requires read-back of the same body.
An unconfirmed renewal cannot extend the local deadline. The listener
stops and attempts withdrawal if its deadline passes.

- Monitor each host's offset from the store clock. The guarantee requires
  at most 500 ms of offset, consistent reads and a commit timestamp
  truncated by at most one second. The [clock checks](../../../crates/cellule-logic/service_availability.rs)
  charge read time and reject potentially late commits.
- By default budget one conditional object per service node and incarnation. Each
  renewal reads authority, writes that object and checks its receipt.
  It leaves the fleet head unchanged. Never delete or restore a heartbeat
  independently.
- Enable S3 versioning and retain versions through all validity and retry
  windows. Configure the [writer](../../../crates/cellule/durability/raft/fleet_catalog/service_batches.rs)
  with `with_service_heartbeat_batches(policy, epoch)`. Run `serve_heartbeat_batches`.
  Fence replacements with a strictly greater writer epoch.
- Provision dedicated [mTLS credentials](../../../crates/cellule/durability/raft/discovery/heartbeat.rs).
  Call `with_remote_heartbeat_batches(policy, route)` before opening journals.
- Check placement across 32 shards, each limited to 64 rows and 64 KiB.
  Renew at staggered five-second slots. Missing versions, writer failure or
  full shards can block admission. Change policy or roll back only on fresh boots.
- Expiry preserves the publication and partition slot until recovery or
  explicit withdrawal. Identity claims survive both. Expiry cannot remove a voter.

## Replace or withdraw a boot

| Event | Required action |
| --- | --- |
| Initial registration conflicts | Call `reissue_service_registration` with a fresh ID. Persist before retrying. Require an advanced revision, neither ID in the journal, an unchanged reservation and no published boot |
| Interrupted journaled listener | Reopen the same journal. Once recovery succeeds, reread the binding before deciding whether to replace a predecessor |
| Unconfirmed publication without a local journal | Reconcile through `publish_discovery_service` with the original ID and payload. Check the current boot before attaching or replacing |
| Unconfirmed withdrawal or crash without a local journal | Read the current binding. Retry withdrawal only for your boot. A revoked binding can still be withdrawn by its known boot ID |
| Restart, changed address or new certificate | Set `replaces` to the current boot ID. Publish under a fresh request with a new leaf. The old listener stops on its next verified refresh |
| Defunct owner or stale trust | Check the renewal reason, current binding and credentials. Let the listener rejoin. If it exits, publish a replacement before restarting |
| Compromised credential | Revoke the affected application or gossip fingerprint. Replace or withdraw the binding by its known boot ID |
| Change trust anchors | Withdraw all service boots before opening a managed campaign. Republish only after the final floor with the new trust set |
| Retire or promote | Call `withdraw_discovery_service` for the exact current boot. Then cancel the reservation or register it as a managed host |

The [listener](../../../crates/cellule/durability/raft/discovery/listener.rs)
retires a defunct instance, discards pending traffic and retains its port.
It waits through disruption holds and spreads retries across the fleet.
It advances only the gossip generation of its own verified boot, at most
three times per ten minutes per listener. It reads back the committed
successor before exchanging new messages. An authoritative rejection
stops the listener.

Failed reads cannot
extend the five-second discovery trust deadline. The certificate claim
survives withdrawal, cancellation and storage admission.

## Size and inspect

Each partition holds at most 512 service publications in addition to managed
participants. Size for the largest assigned partition. Leave room for
growth and churn. Partition count is immutable.

The [monitor](../../../crates/cellule/durability/raft/discovery/observation.rs)
reports role, generation and observations. Local pages include service
rows. Remote counts include published services, even when unreachable.
Revocation counts cover managed nodes and local services. The managed
rollout summary tracks storage participants.

The fleet still shares a conditional catalog head. All participants read
the managed roster. Publishing, replacing or withdrawing a service boot
advances the control revision. A generation-only renewal preserves probe
evidence, but can still race a catalog write. Limit bursts during repair. The
[qualification runner](../../../tools/multi-raft/README.md) separates
catalog trials from live discovery and voter recovery.
