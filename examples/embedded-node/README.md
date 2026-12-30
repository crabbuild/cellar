<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Embedded node

Run a Cellule node inside your own process, with your own runtimes, listeners and
shutdown signal.

## Run it

```sh
cargo run -p cellule --bin cellule-example-embedded --locked
```

The program listens on port 9876 and keeps its data in `examples/.cellule/embedded`.
When it prints `embedded example ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists the prerequisites.

## Try it

```sh
curl -sS -X POST http://127.0.0.1:9876/counters/alpha
# {"count":1}

curl -sS http://127.0.0.1:9876/counters/alpha
# {"count":1}
```

Press Ctrl-C in the first terminal. The program drains the node, then prints its
shutdown report:

```json
{"application_work_drained":true,"cells_drained":true,"ingress_drained":true,"outcome":"stopped"}
```

Start it again, and the count is still there.

## The key code

You start the node, choose when it stops, and check how it stopped, from
[main.rs](main.rs):

```rust
let node = Node::start(config, services, graph(), applications).await?;
let outcome = node
    .run_until(async {
        #[cfg(unix)]
        cellule::asyncrt::select! {
            _ = terminate.recv() => {},
            _ = tokio::signal::ctrl_c() => {}
        }
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
        ShutdownMode::Preserve
    })
    .await?;
let NodeOutcome::Stopped(report) = outcome else {
    anyhow::bail!("node failed: {outcome:?}");
};
```

## How it works

```text
 your process
 ├── host runtime         runs HTTP, handlers and storage effects
 ├── core runtime         runs the actor that decides ownership
 ├── public listener      127.0.0.1:9876
 ├── internal listener    for other nodes, on a free local port
 └── Node                 uses all four, and returns a NodeOutcome
```

Keep both runtimes alive until `run_until` returns. A `Node` never reads signals or
exits the process for you.

## Adapt it

| Concern | Change |
| --- | --- |
| Durability | This node has no fleet, so its state exists only on this disk. Set `NodeServices::fleet` to add storage and replication. |
| Peer identity | The example makes up a peer key at each start. The nodes of a fleet must share one. |
| Data directory | Give every running node its own. Cellule refuses a directory that is in use. |
| Shutdown | Use `ShutdownMode::Handoff` when the node will not come back. Trust the stop only if every phase in the report drained. |

Next: [embedding](../../docs/10-embedding.md) and
[operations](../../docs/17-operations.md).
