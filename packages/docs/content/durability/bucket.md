# Bucket durability

A bucket-backed node waits until object storage covers the write. Move the upload forward to see when it can reply.

A local SQLite commit alone leaves the output gate closed.

## From a page to a proof

Cellar captures SQLite’s write-ahead log as LTX. Success waits for storage coverage and an ownership check.

```mermaid
flowchart TD
  A[Local commit] --> B[Capture LTX]
  B --> C{Bucket covers write?}
  C -->|No| D[Hold reply]
  C -->|Yes| E{Same owner and epoch?}
  E -->|Yes| F[Release after gate checks]
  E -->|No| G[Refuse success]
```

## Before using a store

Exercise conditional writes, ranges, pagination and recovery against the actual provider. Use independent staging and production credentials and prefixes. A healthy HTTP endpoint cannot establish these storage semantics.

## During an outage

A delayed upload can hold a reply even after the local count changed. Inspect the pending proof, the store and node health. Reconcile a timed-out request through a business operation ID before repeating it. Restore from the required history and test an acknowledged read and a new write.

This path differs from [Raft S3](s3.md), which requires consensus as well as command-specific archive coverage.

[Storage transactions](../../../../docs/06-storage-transactions.md) · [Object store and fleet topology](../../../../docs/13-fleet-topology.md) · [Recovery](../../../../docs/18-recovery-backup.md)

## Walk through a write at epoch 12

Suppose a cart changes at position 42. Its current owner has epoch 12. SQLite may already contain the cart and its receipt while a covering upload waits for a slot. The gate compares the proven position with the ticket.

Once it has a covering bucket proof, the actor emits `VerifyOwnership` for the cell and epoch. A successful verification lets the gate settle. Later writes have their own requirements.

| Evidence at the owner | Response for position 42 | Why |
| --- | --- | --- |
| SQLite commit, bucket through 41 | Held | The upload does not cover this update |
| Bucket through 42, authority check outstanding | Held | The object store cannot reject a stale owner by itself |
| Bucket through 43, ownership record still names this owner at epoch 12 | Eligible | The update is covered and authority is current |
| Bucket through 43, ownership record has changed | Refused | Durable objects under the old epoch may be orphaned |

### Distinguish overload from a stalled upload

The [timeout example](https://cellule.dev/docs/durability/bucket/#example-code-1) shows the deadline calculation. A queued write gets one budget after the later of its start and the most recent node proof, capped at six budgets from its start. Once the covering capture begins, the budget runs from that capture. An earlier request deadline can still end the client’s wait.

Use this small calculation to check a timeline. Inputs are monotonic milliseconds relative to the same clock. The numbers illustrate one budget, independent of deployment defaults.

```python
start, budget = 1_000, 10_000
last_node_proof, covering_capture = 8_000, 9_500
queued = min(max(start, last_node_proof) + budget, start + 6 * budget)
in_flight = max(start, covering_capture) + budget
assert queued == 18_000
assert in_flight == 19_500
```

If the queue is advancing, compare write arrival rate and upload capacity. If a covering capture has started and progress stops, investigate that upload and its storage path. Increasing every deadline can hide a stalled dependency.

## Run the process test

With the pinned Rust toolchain and cargo-nextest installed, run the public daemon test from the checkout root. It uses a temporary development store and starts real application processes.

```sh
cargo nextest run --locked -p cellar-main \
  --test native_daemon --test-threads=1
```

Inspect [the fixture](../../../../crates/cellar/tests/support/native_daemon_counter.rs) for the deployment pointer, installation and owner transitions. For a candidate object store, repeat the recovery drill with isolated storage and preserve a ledger of acknowledged and uncertain writes. The local fixture cannot establish the behavior of a remote provider during a partition.
