<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Service-only Foca listeners

Purpose: Let provisioned applications discover one another without becoming storage hosts.

Status: **Experimental** · [Managed Foca](gossip-discovery.md) · [Partition sizing](discovery-scale.md)

One Raft fleet catalog can serve managed storage hosts and service-only
listeners. Both roles share authenticated local Foca exchanges. Only managed
hosts appear in the storage trust roster or qualify for recovery probes.
Ordinary lease-based fleets still use their existing directory.

```text
provisioner → reservation → service publication → local Foca listener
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
the local bind address.

```rust
use cellule::raft::hosting::{FleetDiscoveryListener, FleetServiceRegistration};

let registration = FleetServiceRegistration {
    reservation,
    process,
    address: application_address,
    replaces: None,
};
let node = registration.reservation.spec.node;
let commit = catalog.publish_discovery_service(
    &cut, &request, &registration, &options, timeout,
).await?;
let boot = ProposalId::new(request.id)?;
let owner = FleetDiscoveryListener::new(&catalog, node, boot, process, options)?;
owner.run_bound(socket, stop).await?;
```

Supply a fresh request against the reservation cut. Keep the socket bound
until the listener takes ownership. Alternatively, `run(stop)` binds the
configured port after reading the publication. The listener runs in the
catalog execution domain. Signal the watch channel and await its return
before releasing resources. The application owns shutdown of its service.

Startup rechecks an expired catalog read after certificate verification.
Only a fresh cut with the identical service binding can open traffic.
In large partitions, congested listeners retry cold joins one seed at a
time with randomized delays of five to eight seconds. Probe and trust
deadlines remain unchanged.

## Resolve a dependency

1. Call `catalog.resolve_service(node, timeout)` for a known dependency.
   A missing publication returns `None`. Revocation or an unverifiable
   read returns an error.
2. Verify the application protocol, server identity, process generation,
   capability digest and readiness before using the endpoint.
   The discovery fingerprint authenticates gossip traffic only.
3. Drain `owner.next_refresh()` for local hints. Recheck active dependencies
   independently, including after dial failures and across partitions.
   Discard old connections when a boot or process changes.

The [catalog](../../../crates/cellule/durability/raft/fleet_catalog/discovery_services.rs)
reads a fresh head and the selected record. A result describes one revision.
Publication does not prove that the process is still running. Crashes leave
the binding in place. There is no service lease or automatic expiry.

## Replace or withdraw a boot

| Event | Required action |
| --- | --- |
| Lost response | Retry the original ID and payload. Read current authority before starting the listener |
| Restart, changed address or new certificate | Set `replaces` to the current boot ID. Publish under a fresh request with a new leaf. The old listener stops on its next verified refresh |
| Defunct owner or stale trust | Check the renewal reason, current binding and credentials. Let the listener rejoin. If it exits, publish a replacement before restarting |
| Compromised credential | Revoke the discovery fingerprint. Replace or withdraw the binding by its known boot ID |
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
