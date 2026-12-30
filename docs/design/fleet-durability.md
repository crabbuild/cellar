<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Fleet durability

Purpose: Acknowledge a write once follower disks hold it, and finish the object-store upload behind the reply.

Status: **Implemented** · [Usage](../13-fleet-topology.md) · [Recovery guide](../18-recovery-backup.md) · [Code](../../crates/cellule/durability/log/mod.rs)

The owner streams commits to followers and uploads every write to the bucket.
The experimental [protected profile](#protected-profile) adds placement and exposure limits.

## How a write is acknowledged

```mermaid
sequenceDiagram
    participant C as Client
    participant O as Owner node
    participant F as Each follower
    participant S as Object store
    C->>O: Request that writes
    Note over O: Commit to the cell's SQLite file
    par Fleet proof
        O->>F: Append to the owner's node log
        Note over F: Sync to disk
        F-->>O: Confirmed
    and Bucket proof
        O->>S: Upload the transaction
        S-->>O: Stored
        O->>S: Read the owner record
    end
    Note over O: The first complete proof opens the output gate
    O-->>C: Response
```

The gate holds HTTP headers and bodies, RPC replies, WebSocket messages and outbound calls.

Before the first fleet reply, the owner marks its lease so recovery checks the
followers. After one upload interval waiting for that marker, direct bucket
uploads begin. The owner stops serving if its lease expires.

| | Fleet proof | Bucket proof |
| --- | --- | --- |
| Evidence | Every installed follower synced the write | The bucket holds the write, and this node still owns the cell |
| Cost | One peer round trip and a disk sync | Object-store round trips |
| Survives | Loss of the owner and all but one follower | Loss of every node |
| Available | Two or more live nodes | Always |

### The follower journal

Under a durable root, followers confirm small appends from two alternating
[journal files](../../crates/cellule/durability/log/follower_journal.rs).
[Upkeep](../../crates/cellule/durability/log/follower_upkeep.rs) runs alongside appends.

```mermaid
flowchart LR
    A["Append"] --> W["Write two copies of the record,<br/>and the end before it"]
    W --> S["Sync the file once"] --> C["Confirm"]
    C -.-> E["After a pause:<br/>publish the last end"]
    C -.-> F["After a full file:<br/>move its rows to a batch,<br/>blank it for its next turn"]
```

At half capacity, upkeep checkpoints the spent file and uses that read to blank up to eight ranges.
After a separate checkpoint it blanks the whole file. File and directory syncs precede the ready mark.

A hash chain across both files distinguishes interrupted appends from damage.

| What recovery finds | What it does |
| --- | --- |
| An append that a crash interrupted | Keeps every confirmed write before it |
| One damaged copy of a record | Uses the other copy |
| Two damaged copies, a missing file or a broken chain | Refuses to certify the log |
| No intact copy of the last record, and its end not yet published | Takes it for an interrupted append, so it cannot report the loss |
| A whole file that went back to an older state | Takes it for the current one, so it cannot report the loss either |

An append publishes the end of the one before it. If none follows within 10 ms,
or the node stops, upkeep does so. If upkeep fails, the next append first moves
all rows to a batch. On Linux, appends use a data sync, because they only
overwrite durable blocks. Other systems use a full sync.

Keep the session directory intact. The protected profile uses immutable batches.

## Use it

Fleet proofs are the default. Run the same executable on every node:

```sh
CELLULE_NODE=node-a CELLULE_DURABILITY=fleet ./my-app \
  --bucket s3://cells/production --data-dir /var/lib/cellule \
  --listen 0.0.0.0:8080 \
  --internal-listen 10.0.1.11:8081 --advertise 10.0.1.11:8081
```

Set `CELLULE_DURABILITY=bucket` to wait for the upload on every write. An embedded
host makes the same choice with `NodeFleet`:

```rust
let fleet = NodeFleet {
    lease_bucket: bucket.clone(),
    bucket,
    replica_storage,
    replication: ReplicationOptions::default(),
    log_transport: Arc::new(SignedPeerTransport::from_clients(
        peer_http.clone(),
        peer_http.clone(),
        peer_auth.clone(),
    )),
    log: LogOptions::default(),
    fleet_durability: true,
};
```

Then check what protects the writes of one node:

```sh
curl -s http://10.0.1.11:8081/state \
  | jq '.durability.owner | {mode, target, installed, reason}'
# {"mode":"fleet","target":2,"installed":2,"reason":"at_target"}
```

| `reason` | What it means | What to do |
| --- | --- | --- |
| `at_target` | Two followers confirm each write | Nothing |
| `below_target` | One follower confirms each write | Add a third node, or check the one that failed |
| `degraded` | A follower failed, so writes wait for the bucket | Check that node's disk and the peer network |
| `no_followers` | No peer has joined | Start another node, or check `--advertise` |
| `bucket_only` | `CELLULE_DURABILITY=bucket` is set | Nothing |
| `exposure_limit` | A protected fleet reached a limit | Check object-store latency and errors |

## When a follower fails

A follower that errors, or stays much slower than its sibling, leaves the
ensemble. Writes continue with bucket proofs, so the guarantee never weakens.

```mermaid
stateDiagram-v2
    state "Bucket proofs" as Bucket
    state "Fleet proofs" as Fleet
    [*] --> Bucket: node starts
    Bucket --> Fleet: backlog uploaded, new followers recorded
    Fleet --> Bucket: any follower fails
```

A new follower starts empty, so the owner first uploads everything it has shipped. While
others serve, one that failed sits out for 2 s, and for up to a minute if it keeps failing.
If both hang at once, the owner may be cut off itself, so it takes others only if they answer.

## When the owner is lost

```mermaid
sequenceDiagram
    participant R as Recovering node
    participant S as Object store
    participant F as Surviving follower
    participant N as New owner
    Note over S: The dead node's lease expires
    R->>S: Claim the dead node's log
    R->>F: Seal the log
    Note over F: Refuses the old owner from here
    F-->>R: Every confirmed write
    R->>S: Upload what the bucket lacks
    R->>S: Record the log as sealed
    N->>S: Claim a cell at the next epoch
```

No node can claim a cell until its previous owner's log is sealed.

| Failure | With fleet proofs | With bucket proofs |
| --- | --- | --- |
| Owner stops, and one follower survives | No acknowledged write is lost | No loss |
| Followers stop, and the owner survives | No loss. Writes wait for the bucket | No effect |
| Every node stops, and their disks survive | No loss. Recovery starts when the nodes are back, even if the crash interrupted every follower in an append | No loss |
| Owner stops, and every follower log is lost before the upload | Acknowledged writes may be missing. Recovery blocks | No loss |
| Object store unreachable past the node lease (`CELLULE_TTL_MS`) | Nodes fence themselves. No acknowledged write is lost | Same |
| Object-store data lost | Restore from a [backup](../18-recovery-backup.md) | Same |

A blocked recovery writes a `log/…loss.json` record and keeps the affected cells unavailable. It
continues if a follower returns with its disk. Never delete these records to make a cell start.

## Guarantees

| Concern | Behavior |
| --- | --- |
| Acknowledgement | A reply means that every installed follower, or the bucket, holds the write. |
| Stale owner | A sealed follower refuses appends, so a replaced owner cannot complete a fleet proof. |
| Unproven write | The request fails with `DurabilityUnproven`. The write may still commit, so reconcile by command ID before you retry. |
| Lost response | It does not tell you whether the write committed. |
| Retained logs | Expired leases and sealed logs stay in the bucket, because later recoveries need them. |

## Protected profile

A protected fleet pins its followers to declared disks, hosts and zones, and
limits how much acknowledged data may wait for upload. When it reaches a limit,
writes wait for the bucket until the backlog halves.

```json
{
  "revision": 1,
  "minimum_followers": 2, "target_followers": 2, "distinct_zones": true,
  "observation_ms": 10000,
  "max_rows": 100000, "max_bytes": 268435456, "max_age_ms": 10000,
  "nodes": {
    "east": {"disk": "11111111111111111111111111111111",
             "host": "host-1", "region": "region-1", "zone": "zone-1"}
  }
}
```

List every node, with more nodes than `minimum_followers`. Each disk ID must match
the `fleet-disk` file in that node's data directory.

1. Call `FleetDurabilityPolicy::provision` once, on an empty bucket prefix.
2. Give every node the same file content in `CELLULE_FLEET_POLICY`, or start it with
   `Node::start_with_fleet_policy`.
3. Keep ordinary nodes off that prefix. The two modes refuse to mix.

A protected fleet can also [require bucket coverage](../../crates/cellule/application/README.md)
for a single command with `Context::fleet_command`.

## Limits

- A single node always waits for the bucket.
- A write has at most two followers. The owner's own disk does not count.
- An ordinary fleet ignores zones when it picks followers. Run one node per zone if
  a follower must be in another zone.
- An ordinary fleet does not cap the data that waits for upload. A long
  object-store slowdown widens the window in the third row of the table above.
- Followers hold business data and receive it over the peer network. Protect both.

## Decisions

| Decision | Reason | Rejected alternative |
| --- | --- | --- |
| Every installed follower confirms | Any one survivor can recover every acknowledged write | A majority, which needs more copies for the same survival |
| Upload behind every reply | The bucket stays the long-term authority | Data that lives only on followers |
| Fall back to bucket proofs | A failed follower costs speed, not safety | Accepting fewer confirmations |
| Skip the owner read for fleet proofs | Recovery seals a follower before it grants new ownership | One object-store read for every write |
| Block when no follower log survives | Silent loss is worse than an outage | Dropping the missing writes and continuing |

## Code map

| Concern | Source |
| --- | --- |
| Follower counts, confirmation and sealing rules | [log_tier.rs](../../crates/cellule-logic/log_tier.rs) |
| Choice and removal of followers | [recruitment.rs](../../crates/cellule/durability/log/recruitment.rs), [log_evict.rs](../../crates/cellule-logic/log_evict.rs) |
| Output gate | [output_gate.rs](../../crates/cellule-logic/output_gate.rs) |
| Log shipping, maintenance and recovery | [durability/log](../../crates/cellule/durability/log/mod.rs) |
| Log options and environment variables | [options.rs](../../crates/cellule/durability/log/options.rs) |
| Uploads and bucket proofs | [backend.rs](../../crates/cellule/durability/replication/backend.rs) |
| Protected profile, exposure and placement | [profile.rs](../../crates/cellule/durability/log/profile.rs), [exposure.rs](../../crates/cellule-logic/exposure.rs), [fleet_placement.rs](../../crates/cellule-logic/fleet_placement.rs) |
