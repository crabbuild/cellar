<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Raft effects

Send an event from one replicated cell to another, and apply it once even when the
sender's leader stops.

[Primitives design](../../docs/design/multi-raft/primitives.md) · [Classes](effects.rs) · [Drill](main.rs)

```mermaid
sequenceDiagram
    participant D as Drill
    participant P as Producer group
    participant R as Receiver group
    D->>P: Emit 7, command 2
    Note over P: Commit the new value and the event together
    P-->>D: Receipt, after S3 coverage
    D->>P: Stop the leader
    D->>P: Emit 7, command 2 again
    Note over P: The new leader finds the stored receipt
    P-->>D: The same receipt
    P->>R: Signed event
    Note over R: Commit the new value and a receipt together
    R-->>P: Signed receipt
    Note over P: Commit the settlement
```

The drill runs three nodes in one process. `Producer` and `Receiver` are separate
namespaces with one group each. It checks that the receiver's value is 7, not 14.

## Run it

You need the Rust toolchain and Python 3.11 or newer. From the repository root:

```sh
cargo build --locked -p cellule --bin cellule-raft-effects
python3 examples/raft-effects/smoke.py \
  target/debug/cellule-raft-effects examples/.cellule/raft-effects \
  crates/cellule/transport/tcp/fixtures/ca.der \
  crates/cellule/transport/tcp/fixtures/server.der \
  crates/cellule/transport/tcp/fixtures/key.der
```

The script runs the drill twice on the same disks. The second run must return the
same receipts and change nothing:

```text
Two producer/receiver runs passed; executable sha256=...; logs=.../raft-effects
```

Each run writes `examples/.cellule/raft-effects/result.json`:

```json
{
  "emitted": 1,
  "primary_replaced": true,
  "producer_value": 7,
  "receiver_value": 7,
  "settled": 1,
  "stopped_primary_retained_calls": 0
}
```

`settled` counts the events whose receipt the producer has committed. The last field
counts calls that the stopped leader left unfinished, so it can vary. The new leader
reconciles them from committed state.

## Send and receive

The producer declares a lane with a fixed target, then emits inside a command. The
event and the SQL change commit together or not at all:

```rust
let outbox = RaftOutbox::new(key, RaftOutboxLimits::default())?
    .binding(LANE, BINDING, target, routing)?;

// Inside the "Emit" command:
context.sql().execute("UPDATE producer SET value=value+?1", [amount])?;
Ok(context.emit(LANE, input)?.to_be_bytes().to_vec())
```

The receiver names the sources that it trusts, then handles each event in one
transaction with its receipt:

```rust
.inbox("Receive", [43; 32], inbox, |context, payload| {
    let amount = i64::from_be_bytes(payload.try_into()?);
    context.sql().execute("UPDATE receiver SET value=value+?1", [amount])?;
    Ok(amount.to_be_bytes().to_vec())
})?
```

A node delivers only when its host options set `RaftHostOptions::effects`. A class
with an outbox refuses to start without it.

## What you can rely on

| Concern | Behavior |
| --- | --- |
| Repeats | A lane resends identical signed bytes until it has a receipt. The receiver answers a repeat from its stored receipt. |
| Order | A lane delivers one event at a time, in order. Other lanes continue. |
| Refusal | An event that the receiver keeps refusing blocks its lane. There is no dead-letter queue. |
| Settlement | Only a valid signed receipt settles an event. An HTTP 200 does not. |
| Trust | The receiver checks the source, the lane and the signature before it runs your code. |
| Backpressure | `emit` returns `Overloaded` when the outbox is full, and the command commits nothing. |

Delivery to a system outside Cellule needs your own `RaftEffectSink`, which must
return a receipt signed for the configured target.

## Adapt it safely

- The keys in [main.rs](main.rs) and the TLS files are public development values.
- Copy the namespace setup from the [counter example](../raft-counter/README.md). It
  uses the public provisioning API, and this drill uses an unstable one.
- Lanes, limits, targets and keys are part of the class contract. Changing one needs
  a fresh namespace.
- Keep the whole directory between runs. A later run opens the archives that the first
  run created, and never creates them again.
