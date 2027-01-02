<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Foca discovery for managed Raft fleets

Purpose: Use Foca to find changed endpoints while keeping boot authorization in the catalog and voting authority in each Raft group.

Status: **Experimental** · Scale qualification pending · [Discovery operations](discovery-operations.md) · [Fleet scale](fleet-scale.md) · [Foca](https://docs.rs/foca/2.0.0/foca/)

## One discovery instance per host and fleet

The managed directory reads every eligible endpoint by default.
Enable targeted resolution independently of Foca. The
[catalog](fleet-scale.md#where-todays-bounds-matter) holds 1,024 live
managed slots. [Service-only listeners](service-listeners.md) use separate partition slots.
[Pin the partition count](discovery-scale.md#choose-the-gossip-partitions)
at fleet creation to limit each gossip roster.

```rust
host.targeted_directory = true;
host.max_control_bytes = 64 * 1024 * 1024;
host.foca = Some(RaftFocaOptions::new(bind, advertise, roots, chain, key)?);
```

Use private addresses, DER roots and a distinct dual-role leaf for each enrolled name.
[TLS](../../../crates/cellule/durability/raft/discovery/tls.rs) carries one request and at most one reply. A receipt alone proves transport delivery only.
The [owner](../../../crates/cellule/durability/raft/discovery/service.rs) samples authorized peers. Omit `foca` for targeted reads alone. Reserve control headroom for other services.

```mermaid
flowchart LR
    C["Fleet catalog"] -->|Authorized boots| D["Directory owner"]
    D -->|Verified local partition| A["Cellule adapter"]
    F["Foca state machine"] <--> A
    A <--> T["Private discovery sessions"]
    A -->|Refresh hints| D
    V["Storage pin and process view"] --> D
    D -->|Verified endpoint| R["Raft transport"]
    Q["Range router"] -->|Resolve voter IDs| D
    Q -->|Verify membership| G["Raft group"]
    R --> G
```

The instance can learn the full roster of participating nodes. A member
record costs memory. It does not reserve a socket, create a Raft peer pool,
install a route or grant namespace access. Preserve the ordinary fleet lease
and unmanaged Raft paths.

## Follow a restart

C returns from approved maintenance with its original disk and a new process.
A shares a group with C. D has never routed a request to C.

```mermaid
sequenceDiagram
    participant C as C
    participant F as Fleet catalog
    participant V as Node directory
    participant B as Seed B
    participant A as A
    participant D as D
    C->>F: Bind authorized boot and discovery address
    C->>C: Sync lifecycle record
    C->>V: Publish process view
    C->>B: Authenticate and announce
    B->>C: Feed known members
    C->>B: Broadcast change after joining
    B->>A: Relay change hint
    B->>D: Relay change hint
    D->>D: Record hint without resolving Raft addresses
    A->>F: Verify current boot
    A->>V: Read pin and process view
    A->>A: Validate and replace stale endpoint
    A->>C: Resume authenticated replication
```

Targeted polling skips remote views matching the exact authorized boot and storage identity.
Read the local process view on each scheduled check. An exact match to the installed startup view skips the separate pin read and grants no authority.
Changed views, new boots and explicit lookups require both pin and view. Restart preserves voter identity.

## Join and bootstrap

1. An authorized provisioner registers the node. Bind the optional address and certificate fingerprint
   to the exact boot. Require engine sync, process publication and local checks before discovery.
2. Resolve retained peers, learners and both voter sets during joint consensus.
   [Cold voters](../../../crates/cellule/application/consensus/group_client/startup.rs) request missing birth endpoints
   together under the startup deadline and recheck authority before attachment. They never wait for SWIM.
3. Spread up to three contacts from a random offset. On [resume](discovery-operations.md#bound-rejoin-storms), prefer renewed peers once.
   Advance one roster position per cold retry. Above 64 owners in a partition,
   wait 2.1–3.1 seconds between attempts. Signed changes preserve the minimum.
4. Above 64 owners, when 10% of the partition or 64 peers are missing,
   sample connected peers three times then [try a missing peer](discovery-operations.md#bound-rejoin-storms) when eligible.
   [Renewed owners](discovery-operations.md#bound-rejoin-storms) also sample the roster.
   Only authenticated packets establish membership. Keep polling the catalog.

Probes use the boot's cached discovery address without fetching a storage pin and process view.
The address permits only discovery traffic. Boots without one cannot participate in Foca.

## Identity and rejoin

Scope each instance to one cluster, fleet incarnation and catalog ID. Implement
[Identity](https://docs.rs/foca/2.0.0/foca/trait.Identity.html) using the
following values. Validate remote identities against the trusted roster before
allowing them into Foca. A claim newer than local trust prompts a bounded index
refresh. Discard the unverified claim.

| Field or method | Rule |
| --- | --- |
| Identity | Node ID, catalog boot epoch, process and discovery generation. Bind the session to the exact boot ID and key |
| `addr()` | Stable node ID within the fleet. Never use a socket address as identity |
| `win_addr_conflict` | Compare verified boot epochs first, then discovery generations within the same process. Reject conflicting processes at equal epochs |
| `renew()` | Return `None`. Only catalog admission can establish a new boot |
| SWIM incarnation | Internal to Foca. It cannot change any boot, route epoch, Raft term or member ID |

Handle [notifications](https://docs.rs/foca/2.0.0/foca/enum.Notification.html)
as observations. A node may appear under a new identity without changing
liveness, so handle `Rename` even if no `MemberUp` follows.

| Event | Cellule action |
| --- | --- |
| `MemberUp` or `Rename` | Coalesce a refresh for a needed peer. Close obsolete sessions once catalog evidence confirms the change |
| `MemberDown` | Record suspicion and prioritize verification. Continue Raft traffic. Never evict, isolate, reassign or release capacity |
| `Active` | Advertise the current published view revision. Do not change host readiness |
| `Idle` | Retry seeds and catalog samples with backoff |
| `Defunct` | Fall back to targeted resolution. Recheck local ownership before requesting a new discovery generation |

A new boot starts at generation one. The supervisor can then
[advance only the discovery generation](discovery-operations.md#recover-discovery-without-restarting-raft).
It starts a replacement with a freshly
authorized generation. Never immediately reuse a down identity. Confirmed local
supersession fences the host even if Foca reports it active.

## Host adapter

Keep Foca private to the Raft host in `cellule`. Keep `cellule-logic`
dependency-free. Use a labeled execution-domain random stream through a private
adapter for Foca's [rand 0.10 dependency](https://docs.rs/crate/foca/2.0.0/source/Cargo.toml.orig).
Cellule currently exposes rand 0.8. Keep the workspace dependency and lockfile
explicit and review the MPL-2.0 distribution requirements.

Use one owner to serialize `handle_data`, `handle_timer`, announcements and
local broadcasts. Run network operations outside the synchronous
[Runtime](https://docs.rs/foca/2.0.0/foca/trait.Runtime.html) callbacks.
Do not hold locks across awaits.

| Callback | Responsibility |
| --- | --- |
| `send_to` | Return a [matching reply](../../../crates/cellule/durability/raft/discovery/exchange.rs) on the caller's connection. Dial other verified peers within budget. Cancel changed destinations |
| `submit_after` | Schedule every timer against the domain monotonic clock. Retain the instance generation and order overdue events using Foca's timer ordering |
| `notify` | Copy needed fields into owned observations. Never apply a membership change from this callback |

Reserve timer space separately from droppable traffic. Never silently skip a
timer for a running instance. If timing guarantees or memory bounds fail,
retire that instance, record the failure and use targeted resolution. Discard
its events only after retirement. A replacement cannot receive stale timers.

## Wire and broadcast contract

Use private mutual TLS 1.3 with ALPN `cellule-foca-1`, separate from Raft queues.
Check the destination name, boot's catalog leaf pin and incoming source under current trust.

- Send cluster, fleet and catalog IDs, a two-byte length and a bounded packet.
  Receipt 1 ends the exchange. Receipt 2 adds a two-byte length and one bounded
  response. Require clean TLS shutdown. Verify both identities and match the original request.
- With large-partition probe timing, unless shedding load, one failed probe can send its subject a single suspect record within the gossip budget.
  Only Foca's newer incarnation for that boot can return in a payload-free reply. Run every timer. Forward `TurnUndead` only if Foca still records that exact identity as down.
- Supply a bounded [Codec](https://docs.rs/foca/2.0.0/foca/trait.Codec.html)
  for headers and members. Validate indirect targets and forwarded identities
  against the scoped roster. Never dial a payload-supplied address.
- Use `with_custom_broadcast` and `add_broadcast` after process publication.
  Carry subject node, boot epoch, process and view revision. A relay authenticates
  the last hop only. The payload carries no route, secret or voter list.

Implement [BroadcastHandler](https://docs.rs/foca/2.0.0/foca/trait.BroadcastHandler.html)
with a bounded recent-item cache. Return `Ok(None)` for duplicates and
out-of-scope items. For a new valid hint return a key that invalidates previous
queued hints for the same subject. Coalesce verification by node.

Keep the hint cache separate from verified revision floors. A future claimed
revision cannot suppress a later, different hint, cause repeated reads or
advance trust. Verification reads the actual current record regardless of
the claimed value. Expire duplicate suppression on the domain clock.

## Resolve a Raft endpoint

1. Prioritize only peers required by local replicas, pending work or a
   requested route. Recheck current catalog transport eligibility and boot.
2. Read the pin and process view. Validate disk, engine, process, protocol,
   label, TLS name and address. Recheck the binding after asynchronous work.
   Reject a rollback or conflicting contents at the same revision.
3. Install through `accept_node_view`. For a route miss, resolve the selected
   range and obtain a fresh membership observation from an authorized peer.
   The group still checks its epoch, membership and leadership.

During replacement, [each voter](../../../crates/cellule/durability/raft/transport_shared.rs) resolves the committed learner independently.
A seeded learner uses its bootstrap permit to identify missing original peers.
Restoring a route requires current membership, trust and storage checks.

Keep the [independent trust loop](discovery-operations.md#keep-trust-current), pinned-peer refresh and on-demand lookup active.
An unreadable catalog blocks new authorizations. Existing lease and log limits still apply.
A transient read failure cannot revoke a valid boot.

## Operating bounds

Probe timing is fixed at owner startup. Validate [Foca settings](https://docs.rs/foca/2.0.0/foca/struct.Config.html)
before starting. Measure the entire probe path, including cold TLS handshakes.

| Control | Starting value per host |
| --- | --- |
| Membership | Allow 1,024 managed slots per fleet and 512 service-only slots per partition. Above 2,048 live and retained identities, switch to targeted lookup and request a signed renewal with cause `membership_capacity` |
| Probes | Above 64 local participants or 64 reservations per partition on average, start with 3 s probes, 750 ms RTT and 30 s suspicion. Otherwise use 1 s, 200 ms and 5 s |
| Dissemination | Up to 10 transmissions. Above 64 participants gossip to one peer per second, otherwise two every 500 ms. Reserve two outgoing slots for other traffic |
| Rejoin | Notify down members and remember down identities for one hour. Stagger announcements every 20–40 s at full coverage |
| Sessions | Four inbound and four outbound connections, including handshake, receipt and any reply. Close after each exchange |
| Probes | Send protocol traffic before seed announcements. Above 64 participants, connected owners reserve one outbound slot and 8 KiB for probes and replies |
| Memory | 8 KiB maximum frame including envelope. Set Foca's packet limit to the remaining payload. Trial 8 MiB for adapter state, timers, packets and Foca |
| I/O | 64 KiB/s outbound with 128 KiB burst. Up to 256 pending hints, four background reads in flight and eight background endpoint lookups per second |

For five seconds after a successful transfer takes at least 250 ms, slow gossip to once every four seconds and pace [rejoin samples](discovery-operations.md#bound-rejoin-storms).
Timer lag of 125 ms, dial timeouts, full send slots or one-second-old trust also slow gossip and pause samples for five seconds. Direct announcements, probes and trust checks continue.

Throttle excess packets and advisory refreshes first. Reserve separate work for
self-fencing and recovery. Count Foca backlogs, timer lag, handshakes, bytes,
false suspicions, degraded time and publication-to-authenticated-RPC latency.
Measure actual memory including TLS separately. Keep IDs out of metric labels.

## Rollout and failure behavior

| Mode | Contract |
| --- | --- |
| Targeted only | Close the listener. Continue independent trust polling and targeted reads. Other peers can still try this authorized boot |
| Observe only | Exchange packets and count proposed refreshes. Clear queued hints. Already issued checks can finish |
| Active | Allow hints to prioritize endpoint checks and direct probes. Qualify against targeted-only operation at 1,000 hosts |

Start with `RaftFocaOptions::observe_only()` or call
`operator.set_discovery_mode(RaftDiscoveryMode::ObserveOnly).await?` on a configured owner.
[Switching](../../../crates/cellule/durability/raft/discovery/mode.rs) between observe-only and active preserves the generation.
Resuming from targeted-only requires a [signed successor](discovery-operations.md).

On shutdown close sessions, join tasks and settle directory work.
A SWIM leave cannot replace managed removal. Only the majority can commit.

## Code map

| Concern | Existing source |
| --- | --- |
| Boot identity and authorization | [boots.rs](../../../crates/cellule/durability/raft/fleet_catalog/boots.rs), [nodes.rs](../../../crates/cellule/durability/raft/fleet_catalog/nodes.rs) |
| Randomness, timers and tasks | [domain.rs](../../../crates/cellule/execution/domain.rs) |
| Publication and verification | [node_directory.rs](../../../crates/cellule/durability/raft/node_directory.rs) |
| Targeted refresh and shutdown | [directory.rs](../../../crates/cellule/durability/raft/group_host/directory.rs) |
| Endpoint installation | [transport_directory.rs](../../../crates/cellule/durability/raft/transport_directory.rs) |
| Group discovery | [router_directory.rs](../../../crates/cellule/durability/raft/group_host/router_directory.rs) |
