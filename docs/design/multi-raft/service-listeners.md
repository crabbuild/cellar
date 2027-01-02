<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Service-only Foca listeners

Purpose: Let provisioned applications discover one another without becoming storage hosts.

Status: **Experimental** · [Managed Foca](gossip-discovery.md) · [Partition sizing](discovery-scale.md)

One Raft fleet catalog can serve managed storage hosts and service-only
listeners. Both roles share authenticated local Foca exchanges. Only managed
hosts appear in the storage trust roster or qualify for recovery probes.
Ordinary fleets can use [lease discovery](../discovery-contracts.md#fleet) without a Raft catalog.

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

Authenticate the workload and authorize a [stable reservation](discovery-scale.md#stage-identities-before-managed-admission).
Stage heartbeat batching and application read sharing independently.
Use [foreground enrollment](../../../crates/cellule/durability/raft/discovery/enrollment.rs) to reserve
or verify that identity, issue a fresh boot and follow one mixed issuer campaign.

```rust
let publishers = catalog.with_remote_heartbeat_batches(policy, route)?;
let enrollment = FleetServiceEnrollment {
    spec, reservation, replaces: None, campaign: Some((operation, change)),
};
enrollment.run(&publishers, directory, issue, stop).await?;
```

Persist the reservation request and use the exact prior boot for a replacement.
The host’s `issue` callback binds fresh sockets and returns `FleetServiceMaterial`.
Give each boot a separate discovery and application leaf valid for the registered name.
Use the old discovery issuer through overlap and the new issuer thereafter.

Cellule checks the leaf, installs both roots and follows the fleet floor.
Provide client trust for the application separately. No signing keys enter the catalog.
Keep both journal directories together. Each handoff needs a free endpoint while the old boot runs.
A failed preflight leaves the old boot running. Committed replacement can interrupt old calls.

For `run_with_heartbeat_changes` or `run_supervised`, start the command watch at `None`.
Send `FleetHeartbeatHandoff` with the current endpoint and a publisher from the same catalog.
Pin remote writer epochs. Confirm the live boot and format via `service_status`.

For manual publication use `FleetDiscoveryListener::for_durable_registration`.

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
the request. To own withdrawal too, call `publish_discovery_service` and attach with `FleetDiscoveryListener::new`.

Startup rechecks expired catalog reads after certificate verification and requires an identical fresh binding.
Each listener-owned generation accepts authenticated traffic immediately but waits 500–750 ms before announcing.
Peers use that interval to verify the new binding independently.

During rejoin backoff the listener still checks trust every 500 ms. A
revocation stops the owner even while its generation write is delayed.
Gossip resumes only after the listener verifies its committed successor.

Congested listeners retry cold joins one seed at a time with randomized
delays of five to eight seconds. The [probe profile](fleet-scale.md)
accounts for staged reservations. The trust deadline stays at five seconds.

## Resolve a dependency

Use a separate application CA policy and distinct `FleetServiceCredentials` for each caller and server boot.
Trust only the intended peer roots. The application must authorize each operation.

```rust
use cellule::raft::hosting::{FleetServiceApplication, FleetServiceResolver};

let application = FleetServiceApplication::new(
    application_socket, server_credentials, protocol, readiness_rx,
    max_assignments, drain_timeout, handle_assignment,
)?;
let owner = owner.with_application(application)?;
owner.run_bound(discovery_socket, stop).await?;
```

Bind before registration. The [server](../../../crates/cellule/durability/raft/discovery/application/server.rs) verifies the reserved name and atomically registers distinct permanent claims for the gossip and application leaves.
Replace both leaves on every new boot.

- Set the readiness watch to true after the application can serve the
  configured protocol. False or sender closure refuses new assignments.
- Keep the handler nonblocking and own all work in its returned future.
  Graceful stop drops pending handshakes and closes the accept socket.
  Admitted handlers have a shared drain deadline of 1 ms to 60 seconds.
  Timeout cancels them and reports an error after attempting withdrawal.
- Revocation, supersession or listener failure can cancel active work
  immediately. Keep the normal durability and ambiguous-outcome checks.

Give callers one scoped `cellule::sdk::FleetServiceResolver` per dependency. Clones share the dial limit.
Configure the same nonzero protocol number on both sides.

```rust
let inventory = FleetServiceResolver::new(
    &catalog, node, protocol, capability_digest, caller_credentials, max_dials,
)?;
let connection = inventory.connect(timeout).await?;
```

The [client](../../../crates/cellule/durability/raft/discovery/application/client.rs)
reads the exact node, verifies the application TLS leaf and checks the
challenge, scope, node, boot, process, capability and protocol on that
connection. Both sides recheck authority before dispatch. A gossip generation
change alone preserves an assignment. The server checks the caller leaf against the same authority cut.

| Boundary | Behavior |
| --- | --- |
| Dial | One deadline of 1 ms to 5 seconds. A missing publication returns `NotFound`. A metadata-only endpoint lacks this protocol |
| Capacity | Up to 32 pending handshakes per server. An unready service returns `NotReady`. Saturated dial or assignment limits return `Overloaded` |
| Use | One assignment per stream. Do not pool it or use it for storage. Reconnect for the next assignment. The caller owns request timeouts |
| Failure | Discard failed dials. Never infer the outcome of an application write from a dropped stream |

Named resolvers and enrolled applications group checks by instance, credential and phase. Manual applications and exact-ID resolvers opt in with `with_shared_reads()`.
After one yield, singletons collect for 1 ms in the [shard queue](../../../crates/cellule/durability/raft/fleet_catalog/service_observations.rs). Only partially filled instance groups wait 1 ms locally. Catalog checks yield once. Queues close before I/O. Verify each instance and connection separately.

- Use `catalog.set_service_read_mode(generation, mode)` with the generation from `service_read_status()`. Reapply overrides on each catalog open.
- Start in `Direct`. In [Shadow](../../../crates/cellule/durability/raft/fleet_catalog/service_reads.rs), each proposed check needs a fresh direct confirmation.
- A mismatch or failed comparison refuses the assignment and forces direct reads. Review counters before choosing `Configured` to honor reader settings.
- For stable signed batches, upgrade every writer before [arming read grants](../discovery-contracts.md). Existing readers can stay in `Direct` during rollout.

Use [generated Rust service RPC](../../../tools/cellule-rpc-codegen/README.md#call-a-named-service-from-rust) or reserve a [named instance](../../../crates/cellule/durability/raft/discovery/application/names.rs) with the digest from `FleetServiceName::new` over namespace, service, protocol and capability.
Labels accept 1–63 lowercase letters, digits or interior hyphens. Publication updates the name index atomically.

- `watch().refresh(timeout)` snapshots up to 1,024 boot IDs. Readiness changes independently.
- Named `connect(timeout)` supports larger names and refuses a full dial budget immediately.
- `connect_queued(timeout)` waits within the same deadline before checking credentials. Clones share up to `max_dials` additional waiting slots. `queued_dials()` counts all waits, including cancellations and timeouts.

In `Configured` and `Granted`, verify the page against the pre-dial index. An existing grant can advance pages under the same index. Refresh a changed index before TLS.
Try up to eight candidates under one deadline. Only absence or explicit unreadiness permits another attempt. Foca hints rank backups.

For other application protocols, `catalog.resolve_service(node, timeout)` returns metadata for one revision. Authenticate the application and readiness separately. Treat `owner.next_refresh()` as a hint.

## Check availability after a crash

Read `catalog.service_status(node, timeout)`. It checks a
[heartbeat](../../../crates/cellule/durability/raft/fleet_catalog/service_availability.rs)
against the current publication and denials. Absence means no publication. Read errors leave availability unknown.

| State | Meaning |
| --- | --- |
| `Unconfirmed` | No heartbeat for this boot and process. Includes externally managed listeners attached with `new` |
| `Live` | The listener confirmed a sequence in the current window. Check application readiness on the authenticated connection |
| `Expired` | The window closed or the timing checks failed. Refuse new assignments and recover with a fresh boot |

Listener-owned registration confirms the first heartbeat before serving.
Individual renewals normally run every 4–6 seconds. After slot contention, pace them at 7.5–8.5 seconds
for a minute. Preserve the five-second confirmation budget and 15-second lifetime during rejoin and overload.
Require exact read-back after a lost response. A missed deadline stops the listener and triggers withdrawal.

- Monitor store clock offset (≤500 ms) and commit timestamp truncation (≤1 s). Require consistent reads.
  [Clock checks](../../../crates/cellule-logic/service_availability.rs) charge read latency and reject potentially late commits.
- Individual publishers share 16 slots. Queueing consumes the previous deadline. Issue after admission and retain timestamps on retry.
  Inspect queue, authority, PUT and read-back peaks in `individual_heartbeat_pressure()` and cancellations in `object_traffic()`.
- Enable S3 versioning and retain history through validity and retries. Configure the [writer](../../../crates/cellule/durability/raft/fleet_catalog/service_batches/mod.rs)
  with `with_service_heartbeat_batches(policy, epoch)` and run `serve_heartbeat_batches`. Send true to drain dispatched calls within their deadlines. Closing the channel cancels calls. Fence replacements with a higher epoch.
- Provision separate [mTLS credentials](../../../crates/cellule/durability/raft/discovery/heartbeat.rs). Call `with_remote_heartbeat_batches(policy, route)` before opening journals.
  Pin `at_epoch` routes with `with_standby` in increasing order. Retries can skip unavailable writers. Only verified receipts renew availability.
- Inspect `heartbeat_routing(shard)`. Call `append_heartbeat_standby` with the current policy and tail pin.
  Persist and distribute the chain to every publisher. Reprovision after eight writers.
  `hold_heartbeat_failover(shard, true)` blocks new local promotions. Dispatched requests may finish.
- Shared checks group carried rows by original version. Reuse GET bytes only after fresh HEAD matches version, ETag, size and commit time. Missing proofs fail closed.
- In `Configured` and `Granted`, group acknowledged remote renewals for 4 ms before a fresh GET. Fresh pin and head checks bracket the GET. Each writer turn and publisher group fetches each original version once by GET. Verify each signed receipt independently.
- Stagger renewals across 32 shards of up to 64 rows and 64 KiB each. Missing versions or a full shard can block admission.
  Expiry preserves the publication until recovery or withdrawal. Identity claims survive both. Expiry cannot remove a voter.
- For a [format change](../../../crates/cellule/durability/raft/fleet_catalog/service_batches/rollout.rs), check `endpoint.heartbeat_batch()` and set `registration.replaces` to the current boot.
  Use a fresh request, process and leaves. Call `preview_heartbeat_change` on the intended writer to size the first two signed rows.
  Preview cannot reserve space or prove version support on an empty shard.
- For rollback, preview and register on `with_individual_heartbeats()`. The old writer can be offline.
  Both directions require confirmed publication and a new heartbeat. Reconcile interrupted journals before retrying.

## Replace or withdraw a boot

| Event | Required action |
| --- | --- |
| Initial registration conflicts | Call `reissue_service_registration` with a fresh ID. Persist before retrying. Require an advanced revision, neither ID in the journal, an unchanged reservation and no published boot |
| Interrupted journaled listener | Reopen the same journal. Once recovery succeeds, reread the binding before deciding whether to replace a predecessor |
| Unconfirmed publication without a local journal | Reconcile through `publish_discovery_service` with the original ID and payload. Check the current boot before attaching or replacing |
| Unconfirmed withdrawal or crash without a local journal | Read the current binding. Retry withdrawal only for your boot. A revoked binding can still be withdrawn by its known boot ID |
| Restart, changed address or new certificate | Set `replaces` to the current boot ID. Publish under a fresh request with a new leaf. The old listener stops on its next verified refresh |
| Defunct owner or stale trust | Check `service_discovery_renewal_scheduled` for the cause and initial delay. Verify binding and credentials. Let the listener rejoin. Replace it if it exits |
| Compromised credential | Revoke the caller, server or gossip leaf with `revoke_discovery_certificate`. Replace affected callers and replace or withdraw affected server boots |
| Change trust anchors | Drain services or use `begin_mixed_discovery_rollout`. Replace exact boots with fresh leaves at each barrier. Use both roots with old then new issuer, then the new root alone |
| Retire or promote | Call `withdraw_discovery_service` for the exact current boot. Then cancel the reservation or register it as a managed host |

`run_supervised` reports `FleetServiceBoot` on a dedicated watch, initially `None`. Clone before awaiting.
Check its fresh page. In-process replacements inherit the mode. Retired handles cannot control successors.
`TargetedOnly` keeps trust checks and direct service. A rate-limited resume leaves gossip suspended.

The [listener](../../../crates/cellule/durability/raft/discovery/listener.rs) retains its port after a defunct event.
It drops pending traffic, waits for disruption holds and staggers retries. Only its verified boot can advance
its generation. Automatic renewals and manual resumes share [three changes per ten minutes](discovery-operations.md#bound-rejoin-storms).
Resume requires a bind and a verified committed successor. Failed reads cannot extend trust. Certificate claims survive withdrawal and cancellation.

## Size and inspect

- Inspect `catalog.heartbeat_shard(node, timeout)` for occupancy, size and writer epoch.
  `catalog.object_traffic().activity` attributes adapter calls by verification phase, managed trust, registration, heartbeat and movement.
  Historical GETs and HEADs are subsets of the corresponding totals. Activity overlaps object totals. SDK retries and storage charges require provider logs.
- Run [`--hybrid-load --sustained-overload --load-repetitions 2`](../../../tools/multi-raft/discovery_scale.py) on isolated versioned RustFS. Test hot and uniform traffic with active and suspended gossip. Shared batches must reduce both uniform reads and bytes against direct batches.
- Steady state requires zero authority PUTs and zero automatic renewals. Check `activity.discovery_renewal` for managed and service generation writes. A generation change needs a fenced catalog commit. Replaying that exact change checks its receipt without another write.
- `--availability-prices` takes GET/HEAD and PUT rates per thousand and the rate per GiB read.
  Run `--hybrid-recovery` for suspended repair or `--hybrid-churn` for ten replacements under writes. Only availability uses RustFS. Compare observed renewals and roster changes with convergence time after the last scheduled replacement.

Each partition allows 512 service publications alongside managed hosts. Size for peak skew and churn. Partition count is immutable.

The [monitor](../../../crates/cellule/durability/raft/discovery/observation.rs)
reports role, generation and observations. Local pages include service
rows. Remote counts include published services, even when unreachable.
Revocation counts cover managed nodes and local services. Mixed campaigns count all service partitions in the rollout summary.

All participants read the managed roster. Boot changes advance the shared catalog revision.
Generation renewals preserve probe evidence but can race catalog writes. Limit bursts during repair. The
[qualification runner](../../../tools/multi-raft/README.md) separates catalog trials from live discovery and voter recovery.
