<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Operating Foca discovery

Purpose: Keep discovery responsive during restarts, overload and credential changes without transferring authority from the catalog or Raft.

Status: **Proposed** · [Foca adapter](gossip-discovery.md) · [Quorum operations](quorum-operations.md)

When [Foca](../../../crates/cellule/discovery/runtime.rs) becomes defunct, targeted resolution continues while authoritative trust is fresh.
The [managed supervisor](../../../crates/cellule/durability/raft/discovery/supervisor.rs) requests a signed successor. [Service listeners](service-listeners.md) renew their gossip generation within the existing boot.
Changing the address or boot key requires a managed restart. The platform supplies certificates and Cellule orders installation.

Check [partition assignment](discovery-scale.md#choose-the-gossip-partitions) for missing peers. Issuer changes need bidirectional traffic when the catalog lists a local peer.

## Recover discovery without restarting Raft

A scheduling stall can leave a healthy voter's discovery identity down at peers for an hour. Increase the generation within the same boot on rejoin.

```mermaid
stateDiagram-v2
    [*] --> Targeted
    Targeted --> Joining: Authorized generation
    Joining --> Active: Foca Active
    Active --> Joining: Idle and seed retry
    Active --> Targeted: Defunct or overload
    Joining --> Targeted: Budget exhausted
    Targeted --> Fenced: Local boot superseded
    Joining --> Fenced: Local boot superseded
    Active --> Fenced: Local boot superseded
    Fenced --> [*]
```

Peers remember C at boot 7, process P, generation 4 as down. P obtains generation 5 with the same replica, disk and log.
Delayed messages cannot undo this change. Boot 8 supersedes both generations.

1. Initialize generation 1 with the exact boot. Store the generation in a
   separate discovery index covered by the catalog head. Include the boot ID,
   epoch, process and protocol. Bind normal and maintenance returns identically.
2. On `Defunct`, instance retirement or re-enable after leaving, stop sending
   under the old generation. Continue verified targeted routing. Revalidate
   the local synced engine, catalog authorization and allowed operating mode.
3. Persist an idempotent request naming the previous generation and boot.
   Require proof of the current boot key and a conditional head update.
   Admit only the checked successor. Refuse overflow, isolation, shutdown,
   removal or a superseded process. A relay cannot request this change.
4. On an unknown outcome recover the exact request from the journal before
   retrying. Only the owning instance may consume the confirmed result once.
   If it might already have sent packets, allocate a successor before reuse.
5. Call [change_identity](https://docs.rs/foca/2.0.0/foca/struct.Foca.html#method.change_identity)
   on the live instance or construct a new one after joined shutdown.
   Invalidate old discovery sessions and announce to verified seeds.
   Wait for `Active` and a successful authenticated exchange before reporting recovery.

Compare generations only within an exact authorized boot. Reject old packet
sources, destinations and relay targets. The [codec](../../../crates/cellule/discovery/codec.rs)
strips stale updates from authenticated replies using the current boot and one
previously verified identity per node. Retired identities can only discard a
rumor. Unknown or newer generations still require catalog verification.

### Bound rejoin storms

- Allow one pending request and three changes per boot per ten minutes, rotations included. Double retry ceilings up to 60 seconds.
- Up to 64 participants use random delays of 1–5 seconds. Larger fleets spread automatic writers by verified roster position. At 1,000 participants the initial window is 45 seconds after a defunct instance and 60 seconds after trust expiry.
- Wall time aligns attempts. Clock skew can cause collisions. Monotonic deadlines and conditional writes still apply. Target five changes per second. Cellule has no global rate enforcement.
- Above 64 owners, sample observed peers for up to 60 seconds after renewal. Wait 400–650 ms, or 750–1,000 ms after slow successes. If one peer remains missing on managed resume, allow three more connected samples spaced 3–5 seconds apart. Stop at convergence. Skip extra samples under pressure.
- Managed and service listeners sample up to 24 local identities on suspension. Above 64 participants, accept immediately and announce after 500–750 ms. For 30 seconds, prefer three sampled boots with newer signed generations once. After three failures alternate one and three contacts until selection, connection or expiry.
- After failing to reach a missing peer, connected owners wait 12–15 seconds, then 24–30 seconds on repeated failures. Success resets the delay. Retry on the next eligible turn without skipping a seed. Cold joins, connected samples, SWIM probes and targeted lookups remain independent.
- With at least 10% or 64 peers missing, whichever is smaller, defer up to 30 seconds beyond the retry deadline if observed membership grew by three since failure and reached a new high within five seconds. Catalog updates alone cannot defer a dial.
- On managed resume, a connected owner at a new high uses a ten-second growth window. The first direct attempt can also wait up to 30 seconds from its first eligible turn after three peers appear. A successful direct attempt, loss of all peers or convergence ends this policy.

Pause generation writes during a pinned terminal proof or loss of authority. Keep targeted routing. Never reset down timers or reuse a retired identity.

- Resume retries up to four conflicts faster only with a fresh, newer head, unchanged boot and binding, and no disruption. Reconcile changed generations through the journal.
- Stagger [resumes](gossip-discovery.md#rollout-and-failure-behavior). Check the listener address and rotate denied or expired leaves while suspended.
- Targeted-only closes even a pending resume listener during renewal. Signed publication continues. Check generation after cancellation or supersession. Other mode changes can be rejected during renewal.
- Resume confirms publication. Wait for fresh active status and traffic before promoting hints or retiring roots.

## Keep trust current

Run a dedicated execution-domain task with reserved I/O capacity independent
of endpoint queues. Schedule polls every 250 ms with randomized initial phase.
Bound each attempt and coalesce overlapping ticks. An advisory notification
can expedite one read, subject to the same rate limit.

| Observation | Required action |
| --- | --- |
| Verified pin and head, unchanged trust roots | Reuse verified pages. Advance the observed catalog revision and the local monotonic success time |
| Changed nodes, generations or credential policy | Verify local ownership first. Invalidate affected sessions and pending completions. Require verified new bindings before use |
| Partial refresh | Keep the last complete revision. Suppress newly affected routes. Never combine pages from different roots |
| Read timeout or throttling | Back off optional reads first. Block actions requiring fresh proof. Do not infer removal |
| Five seconds since last complete trust check | Suspend Foca sends, accepts and installs. Close discovery sessions. Refuse new peer authorizations, placements, stops and repair admissions |
| Confirmed local supersession, incompatible pin or corrupt trust | Fence the local owner through the existing joined close path. Alert immediately |

Targeted [managed transports](../../../crates/cellule/durability/raft/transport_fleet.rs) use the
[independent poll](../../../crates/cellule/durability/raft/group_host/directory.rs) for new sessions, peer selection and placement.
At five seconds or if the poller exits, cached snapshots cannot authorize new work.
Only a complete check restores freshness. New sessions still require authentication.
Existing Raft sessions retain their original validity, lease and log limits.

Keep checking the authoritative pin and head. Apply verified node changes
only against their exact predecessor root. Recheck all claims on insertion.
Rebuild routes on mixed changes or a missed base. Lifecycle changes that
preserve boot and eligibility leave probes running. Hints cannot advance trust.

### Admission and read budgets

- Start with 16 concurrent boot attempts across a managed rollout. Admit
  via the provisioner in staggered waves. Halve concurrency on throttling or
  more than 10% conflicting attempts per minute. Add one after a clean minute.
- Reserve progress for revocation, returning maintenance nodes and recovery.
  Queue new joins and elective placement behind them. Snapshot a proposed
  descriptor batch by digest and preserve individual operation receipts.
- At 1,000 hosts budget about 8,000 baseline pin and head reads per second.
  Preflight the provider's sustained and burst limits, bytes and cost. Require
  30% spare capacity above measured peak, including index, lease and archive I/O.
- On sustained pressure shed elective joins and hint-triggered refreshes.
  If reserved checks miss the freshness bound, degrade explicitly. Never
  lengthen safety windows to reach a performance target.

## Provision and rotate credentials

Before startup, give the certificate agent a `RaftFocaOptions::with_rotation()`
handle. For the same roots, use `rotate(roots, chain, key).await`
for immediate replacement or `rotate_at(unix_ms, roots, chain, key).await`
for scheduled activation. Both return the installed generation. Update boot
configuration and resubmit pending changes after restart.

The host tests a mutual TLS handshake against its registered name before
retiring the old owner. A failed preflight leaves the current owner running.
While a [signed renewal](../../../crates/cellule/durability/raft/fleet_catalog/discovery_index.rs)
is pending, targeted peer resolution continues. Cancellation of the caller
does not cancel publication. Check peer exchanges separately after success.

Restrict listeners to the fleet network. Require a unique leaf, the enrolled
[TLS service name](https://www.rfc-editor.org/rfc/rfc9525.html) and a matching catalog pin.

| Event | Procedure |
| --- | --- |
| First enrollment | Obtain credentials through the platform identity service before announcing. Keep private keys off the catalog, gossip wire and logs |
| Leaf rotation | Stage before expiry. Confirm local installation and verify bidirectional traffic on the new generation |
| Trust-root rotation | Distribute overlapping bundles. Require acknowledgments from all eligible boots or explicit exclusion. Roll leaves, verify new chains, then withdraw the old root and close obsolete sessions |
| Revocation | Pass the SHA-256 digest of the DER leaf to `catalog.revoke_discovery_certificate(&cut, &request, pin, timeout)`. Check `revoked` on every observer after refresh. Rotate to a different leaf. Repair requires separate isolation proof |
| Boot key change | Use the managed restart path and new boot binding. A discovery generation alone cannot rotate a boot key |
| Failed rollout | Pause promotion. Retain the last still-valid configuration only if unrevoked. Expiry or unknown trust degrades discovery. Never disable verification |

[Denials](../../../crates/cellule/durability/raft/fleet_catalog/revocation.rs)
persist across restarts and root changes. Each fleet can deny 4,096 leaves.
Use separate Raft credentials. Reenroll disconnected hosts before joining.

### Replace the fleet trust roots

Construct the same `RaftFocaTrustChange::new(previous, next)` at the issuer
and on each host. Supply DER roots. Both sets must contribute distinct
anchors and the union must fit 128 roots. Compare `fingerprints()` before
launch. Never send private keys to the management server.

```rust
// Once per fleet, using an exact FleetRequestIdentity and current cut.
catalog.begin_discovery_rollout(&cut, &request, &change, timeout).await?;

// Independently on each participating host, including standbys.
rotation.roll_trust(request.operation, change, new_chain, new_key).await?;
```

The [catalog](../../../crates/cellule/durability/raft/fleet_catalog/trust_rollout.rs)
orders the changes. The [owner](../../../crates/cellule/durability/raft/discovery/rollout.rs)
keeps gossip running between steps. Each step consumes one renewal.
A 200 ms slot per boot spreads attempts across the roster. Allow extra time
for rate limits, active disruptions, conflicts and issuer outages.

| Stage | Requirement to advance |
| --- | --- |
| Original | The new identity passes a local handshake under the next roots |
| Overlap | Every participating boot accepts both trust sets before switching leaves |
| Reissued | Verify every participating leaf under the next roots alone. Managed hosts require inbound and outbound traffic within 30 seconds from current managed peers in their partition before withdrawing old roots |
| Final | Keep only the new roots. Confirm all current boots have reached this stage |

- Only a sole managed host in a partition can rely on local preflight. Silent, suspended and revoked managed peers count. Service traffic cannot satisfy the managed check or erase its evidence.
- During mixed reissue, managed hosts contact managed neighbors every 3–5 seconds within the optional dial budget. Services must clear their own issuer barrier.
- Recheck up to four peers per direction for exact boots, generations, pins and freshness before publishing. If a newer revision proves another writer won and the local binding is unchanged, resume the same listener to gather fresh evidence. Otherwise reconcile the original journal. A further renewal may require both roots.

For `CelluleDiscoveryRolloutTrafficMissing`, check `managed_inbound_recent` and `managed_outbound_recent` in `discovery diagnose`. Absent values give no evidence. Check `discovery members` for lagging boots. Resume with the same operation and leaf.
During overlap, restart under the leaf's verifying roots and call `with_overlap(&change)` before attaching the rotation handle.

## Bound memory and traffic

Initial per-host accounting for the 8 MiB discovery experiment follows.
Charge actual allocation capacities, indexes and allocator overhead within
each share. Enforce separate explicit TLS and socket budgets in the host profile.

| Pool | Initial allowance | On pressure |
| --- | ---: | --- |
| Foca members, updates and internal buffers | 3 MiB | Bound decoded members, retained identities and pending updates before admitting another packet |
| Timers | 2 MiB | Reserve slots for the worst callback burst and process due timers before new input |
| Packet buffers | 2 MiB | Drop excess traffic with counters. Protect replies and probes ahead of optional broadcasts |
| Hints, deduplication and work queues | 1 MiB | Coalesce by subject, expire duplicates and drop low-priority work |

Derive the slot count from actual heap entry sizes. Exercise churn across
the full retention hour. Measure Foca's internal growth under the selected
codec and version. If a hard bound cannot be established, keep active mode
disabled until the adapter or budget changes.

[Runtime](https://docs.rs/foca/2.0.0/foca/trait.Runtime.html) requires every
scheduled event. Never drop a timer to save space. Stop admitting input before
reserve exhaustion. If continued operation cannot preserve delivery, retire
the instance and invalidate its generation. Never feed its timers to a new owner.

### Transport qualification

Each direction permits four mutual TLS connections. Reserve two dials for control.
Return a matching Ack, IndirectAck or Feed with the receipt under the same
two-second deadline and byte budget. Only an accepted inbound request proves
listener reachability during rotation. Compare timeouts with other failures
in the console or `connection_failures` in CLI status.

Measure cold and warm p99 challenge round trips against the configured probe
timeout. Include handshake CPU, TLS memory, packet loss and burst joins.
If cold paths routinely exceed it, tune pool sizes and probe timing together.
Compare QUIC and authenticated datagrams under the same identity contract
before adopting another transport. Keep targeted-only mode during investigation.

## Operator response

Scrape `/api/v1/fleets/{fleet}/raft/discovery/metrics` on each observer with a `MetadataRead` grant. Use job `cellule-raft-discovery`, a 15-second interval and labels `fleet` and `zone`.
Pin each target to one observer. Add a `cluster` label wherever fleets can share a name.
Use [discovery set-mode](../../23-cli-reference.md#manage-a-raft-fleet) to suspend even with stale trust. Resume requires `disruption_held=false`, fresh trust and a new signed generation.

- The [alerts](../../../tools/multi-raft/discovery.rules.yml) warn after three automatic renewals in ten minutes. Check `last_renewal`. Rotations and resumes consume slots but do not increase `automatic_renewals`.
- `CelluleDiscoveryTransportPressure` warns after two minutes of local backoff with incomplete coverage. Check `backoff_reason` and compare `feed_requests`, `renewal_samples` (extra requests) and `feed_replies` (accepted replies).
- Compare `fleet:cellule_raft_discovery_retry_targets:count` with the expected observer inventory. Removed targets disappear from that count. An empty `fleet` label excludes the target.
- The five-minute rates require `fleet:cellule_raft_discovery_retry_coverage:ratio` of 1. Every current target must be up with all five counters and enough samples. Missing rates mean unknown traffic. Check trust and quorum independently.
- Compare `fleet:cellule_raft_discovery_outbound_failures:rate5m` with `fleet:cellule_raft_discovery_missing_failures:rate5m` during staggered recovery. The latter is a subset. Under the same prefix, `missing_requests:rate5m` counts admitted dials per second and `missing_deferred:rate5m` counts turns that opened no connection.
- `missing_growth_deferred:rate5m` counts the subset deferred while membership grew. The remainder waited for retry backoff. During upgrades this split appears only when every current observer reports the extra counter. An absent split means the cause is unknown.
- `CelluleDiscoveryCoverageGap` warns after three minutes of incomplete coverage despite accepted inbound traffic within 30 seconds. Compare generations and verify endpoints directly.
- `targeted_only` suppresses coverage and exchange warnings. Stale trust and denied leaves still alert. Test with `promtool test rules tools/multi-raft/discovery.rules.test.yml`.

| Symptom | First action | Evidence to resume |
| --- | --- | --- |
| Healthy quorum, Foca down | Switch to targeted resolution. Inspect timers, credentials, seeds and trust freshness | Verified generation, successful exchange and no backlog growth |
| Correlated failures | Freeze elective work. Compare direct probes across zones, host scheduling and catalog latency | Independent probes and actual group health recover |
| Stale trust | Restore catalog access and check local ownership before enabling new work | Pin, head, affected pages and boot agree |
| Repeated overload | Stop optional traffic. Capture queue and memory peaks. Keep detection local | Stable resource headroom through a full observation window |

## Code map

| Concern | Existing source |
| --- | --- |
| Normal and maintenance boots | [boots.rs](../../../crates/cellule/durability/raft/fleet_catalog/boots.rs), [rejoin/boot.rs](../../../crates/cellule/durability/raft/fleet_catalog/maintenance/rejoin/boot.rs) |
| Trust reader and pin | [nodes.rs](../../../crates/cellule/durability/raft/fleet_catalog/nodes.rs), [catalog](../../../crates/cellule/durability/raft/fleet_catalog/mod.rs) |
| Refresh and fencing | [directory.rs](../../../crates/cellule/durability/raft/group_host/directory.rs), [transport_fleet.rs](../../../crates/cellule/durability/raft/transport_fleet.rs) |
