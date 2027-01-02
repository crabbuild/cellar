<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Distribute service reads

Purpose: Share protected S3 reads across independent application hosts while retaining an exact check for each service connection.

Status: **Experimental** · [Shared discovery](../shared-discovery.md) · [Read contracts](../discovery-contracts.md#resolve-authenticate-and-reuse)

```text
Client catalog A ──┐                          ┌─ pin, head and grant gate
                   ├── dedicated mTLS ─ relay ├─ immutable name pages
Client catalog B ──┘                          └─ signed batch receipts
        │
        └── application mTLS and challenge ── provider ── own admission check
```

The operator explicitly trusts the relay to interpret catalog evidence for the caller. It can influence routing and attest to freshness. Run it inside the catalog trust boundary. A Foca peer cannot nominate a relay. Protect its key like a service directory authority and use a dedicated CA.

## Provision a reader

Open separate catalogs for the relay, application clients and providers. Pin each to the same fleet incarnation, cluster and prefix. Keep local bucket access for direct resolution, watches and rollback. Upgrade all writers before [opening read grants](../../../crates/cellule/durability/raft/fleet_catalog/service_grants.rs).

1. Issue distinct relay and reader leaves. Keep them separate from gossip, storage and application leaves.
2. On a trusted host, set the relay catalog to `FleetServiceReadMode::Granted`. Bind the socket and supply a set of allowed reader fingerprint and service capability digest pairs.
3. Run [serve_service_reads](../../../crates/cellule/durability/raft/fleet_catalog/service_batches/relay/server.rs) in an owned task. On shutdown signal its stop channel and join the task. Replace the listener to change grants or certificates.
4. On each client pin the relay leaf, address and DNS name on a fresh catalog before cloning it. Pass the resulting catalog to a [named resolver](../../../crates/cellule/durability/raft/discovery/application/names.rs) or an exact resolver with shared reads. Set the local policy to `Granted`.

```rust
let reader = client.with_service_read_relay(
    address, "directory.internal", relay_pin, &reader_tls, max_requests,
)?;
let policy = reader.service_read_status();
reader.set_service_read_mode(policy.generation, FleetServiceReadMode::Granted)?;
let service = FleetNamedService::new(&reader, name, application_tls, max_dials);
let connection = service.connect_queued(timeout).await?;
```

## Enforce the boundary

| Input | Rule |
| --- | --- |
| Transport | TLS 1.3, dedicated protocol, explicit pins and catalog ID. Peer chains must cover the bounded session. A connection carries one request at a time |
| Access | Authorize the reader for the exact capability. Check the relay and reader leaves against catalog denials on the protected cut |
| Name page | Retain the cursor on the client. Fetch at most 64 choices and seven backups. Verify the global index during exact resolution before opening application TLS |
| Service endpoint | The relay verifies the binding, signed heartbeat and original commit time. The caller verifies identity, readiness and the challenge, then requests a separate confirmation |
| Deadline | Charge the round trip against the remaining monotonic budget and the original wall expiry. Retain the earliest expiry through provider admission |
| Other roles | Keep provider admission, watch snapshots, storage authorization, Raft membership, lease renewal and writes on their original paths |

Only a confirmed unarmed gate or an individual publication selects the local authority path for endpoint checks. A missing name can trigger fresh local selection. Failed authentication, failed refreshes and transport failures refuse the affected lookup. The relay cannot replay an application call.

## Operate and roll back

- Bound concurrent channels at the listener and concurrent requests per client. Frames are limited to 1 KiB for queries and 16 KiB for responses. A session lasts at most eight seconds or 512 requests.
- Inspect [service_read_relay_traffic](../../../crates/cellule/durability/raft/fleet_catalog/service_batches/relay/client.rs) alongside relay and provider `object_traffic()`. Network requests and physical S3 reads have separate counters.
- Switch the caller catalog to `Direct` with the observed generation to bypass an unavailable relay. A denied relay key grants no direct bucket access. Revoke underlying bucket and application credentials independently.
- Run [full_fleet.py](../../../tools/multi-raft/full_fleet.py) with `--reader-domains 100 --read-relay --interrupt-repair`. Compare against the same schedule without the relay. Include relay S3 costs, connection counts and startup convergence. A loopback run cannot establish cross-host capacity or availability.
