<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# cellule-logic

The pure decision core of Cellule. It decides when a cell starts, who owns it, which
writes are proven, and when it may leave. The host carries those decisions out.

This crate is for people who change or verify the runtime. To write an application, use
[`cellule::sdk`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule/README.md).

![The actor calls the pure decision core, executes effects through adapters and receives versioned completion events.](https://raw.githubusercontent.com/crabbuild/cellule/v0.4.1/docs/diagrams/decision-loop.svg)

## One function, events in, effects out

`on_event` is the only way to change the state. It never does the work itself: it returns
effects. An effect that takes time carries an operation number, and a later event reports
its result under that number:

```rust
// A request for a cell that this node does not know yet.
let op = on_event(&mut state, Event::Request { request: 1, cell: "Account:held".into() })
    .into_iter()
    .find_map(|effect| match effect {
        Effect::ReadOwner { op, .. } => Some(op),
        _ => None,
    })
    .expect("a new cell must read ownership");

// The adapter answers: nobody owns it. The core moves on to claim it.
on_event(&mut state, Event::OwnerRead { op, now_ms: 0, result: Ok(None) });
assert!(matches!(state.phase("Account:held"), Some(Phase::Acquiring { .. })));
```

In production, one [actor](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule/actor/mod.rs) makes these calls, one event at a
time.

## What belongs here

| Decided here | Done by the host |
| --- | --- |
| Which node may own a cell, and at which epoch | Reading or writing the ownership record |
| When output may leave | Holding the response |
| What to evict, and in which order | Closing databases |
| How long to wait before a retry | The timer |

The crate has no dependencies, async code, I/O, locks, clock or randomness. Keep it that
way. Time and every other observation arrive inside an event, so the same events always
give the same decisions. Tests can then explore orders and failures that a real fleet
rarely shows.

## Find a decision

| Area | Source |
| --- | --- |
| State, events, effects and cell phases | [lib.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-logic/lib.rs), [types.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-logic/types.rs) |
| Routing, and which failures may be sent again | [routing.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-logic/routing.rs) |
| Durability proofs and the output gate | [durability.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-logic/durability.rs), [output_gate.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-logic/output_gate.rs), [log_tier.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-logic/log_tier.rs) |
| Recovery before a takeover | [restore.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-logic/restore.rs) |
| Alarms, wakes, cron and queues | [alarm.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-logic/alarm.rs), [wake.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-logic/wake.rs), [cron.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-logic/cron.rs), [queue.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-logic/queue.rs) |
| Event streams | [event_stream.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-logic/event_stream.rs), [subscription_lifecycle.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-logic/subscription_lifecycle.rs) |
| Eviction, memory pressure and balancing | [pressure.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-logic/pressure.rs), [rebalance.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-logic/rebalance.rs) |
| Draining | [drain.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-logic/drain.rs) |
| Raft groups: commands, placement and leadership | [cell_group.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-logic/cell_group.rs), [raft_placement.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-logic/raft_placement.rs), [raft_leadership.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-logic/raft_leadership.rs) |
| Raft fleet planning: capacity, balance and repair | [raft_fleet](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-logic/raft_fleet/mod.rs) |

## Change a decision

1. Find where the event enters `on_event`, and read the state that it touches.
2. Add or change the event, the effect or the transition. Give each new asynchronous
   step an operation number, and ignore completions that no longer match.
3. Run the new effect in an [adapter](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule/actor/mod.rs).
4. Test the order that used to fail, with the late and the lost completion too. Call
   `state.validate()` after each step.

Keep these rules, whatever you change:

- **Compare epochs and operations** before you accept a completion. A late answer must
  not authorize a newer activation.
- **A failed call is not a rollback.** The write may exist.
- **A cancelled task is not a proof.** Only a durability event opens the gate.
- **A plan is not a permission.** The planners in `raft_fleet` propose moves. The host
  still checks capacity, quorum and node state before each one. When a planner finds no
  plan, that does not prove that none exists.

Read [architecture](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/03-architecture.md) and the
[ownership decision](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/adr/002-cell-authority-and-proof.md) before you change
ownership, recovery or the gate.

## Test it

```sh
cargo check -p cellule-logic --locked
cargo nextest run -p cellule-logic --lib --tests --locked
```

Name `--lib` yourself: the manifest leaves the library's unit tests out by default. Test
sequences of events in [tests](https://github.com/crabbuild/cellule/tree/v0.4.1/crates/cellule-logic/tests). Simulation suites behind `cellule_internal_tests`
need an external harness and do not run here.

A change that the host can observe also needs a
[host integration test](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/19-testing-qualification.md).
