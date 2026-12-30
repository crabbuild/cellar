<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Embed a node

Run a Cellule node inside your own process. You keep the runtimes, listeners,
credentials and signals. Cellule keeps cell ownership, durability and an orderly stop.

![Cellule-owned HTTP and an application-owned Axum server dispatch into the same node and cells.](diagrams/hosting-modes.svg)

## Choose a host

| Start with | When | Public HTTP | Signals and exit |
| --- | --- | --- | --- |
| `Host` | Cellule is the whole program | Cellule | Cellule |
| `Node::start` | Your program does other work too | Cellule, on a listener that you bind | You |
| `Node::start_external` | You already run an [Axum server](design/http-hosting.md) | Your server | You |

`Host` reads flags and `CELLULE_*` variables. A `Node` reads neither, so every setting
comes from your code.

## Start a node

Bind the listeners, create the runtimes, and pass them in. This is the shape of the
[embedded node example](../examples/embedded-node/README.md):

```rust
let services = NodeServices {
    host_executor: host.handle().clone(), // runs handlers and network I/O
    core_executor: core.handle().clone(), // runs the actor that decides ownership
    listener,                             // public HTTP
    internal_listener,                    // other nodes and operators only
    peer_http,
    peer_auth: Arc::new(PeerAuth::new(key, "embedded-example")?),
    probe_signer: signer,
    fleet: None, // a single node: its disk holds the only copy
    wall_clock: None,
    http_client: None,
    containers: None,
    metrics: None,
};
let applications = CompiledApplications::default()
    .register("embedded-example", "v1", application)?;

let node = Node::start(config, services, graph(), applications).await?;
let outcome = node
    .run_until(async {
        let _ = tokio::signal::ctrl_c().await;
        ShutdownMode::Preserve
    })
    .await?;
```

`Node::start` returns when the node is ready to serve. It first recovers what the last
run left in the data directory, and returns an error if it cannot.
[Configuration](11-configuration.md#start-a-node-from-rust) shows how to build `config`.

Run the example and change a counter:

```sh
cargo run -p cellule --bin cellule-example-embedded --locked
```

```sh
curl -sS -X POST http://127.0.0.1:9876/counters/alpha
# {"count":1}
```

## Know who does what

| You | Cellule |
| --- | --- |
| Keep two Tokio multi-thread runtimes alive until the node has stopped | Runs its work on them and joins every task |
| Bind two listeners, and keep the internal one off the public network | Serves both, and authenticates other nodes |
| Give each node its own data directory | Locks it, and refuses one that is in use |
| Supply storage clients and the key that all peers share | Renews the lease, claims cells and replicates writes |
| Decide when to stop, and whether to exit | Drains, stops and reports what finished |

Use a multi-threaded runtime for the host. SQLite work is synchronous, and on a
current-thread runtime it would also hold up timers. The core runtime needs one worker
only. More of them add wake-ups to each request.

When such work lasts longer than a few milliseconds, one of Cellule's own `cellule-relief`
threads takes the worker over. For a moment it can run your tasks too, with a stack of
8 MiB and without the thread hooks of your runtime. If your tasks need a larger stack or
the hooks, give the node a runtime of its own.

## Join a fleet

Set `fleet` to a [`NodeFleet`](../crates/cellule/node/embedded.rs) to add an object store,
replication and takeover:

- Give every node the same bucket, prefix and peer key, and a unique name.
- Use the same name in `ActorIdentity` and `PeerAuth`.
- Set `generation` in `ActorOptions` to `signer.public_key_hex()`.
- Give `lease_bucket` a client of its own, without automatic retries. Cellule must see
  every unclear lease write, and other traffic could delay a renewal.
- Choose the proof with `fleet_durability`: `true` waits for followers, `false` for the
  bucket. See [fleet topology](13-fleet-topology.md).

## Deploy new code without a restart

`adopt` builds a new generation beside the old one. New calls use the new generation, and
calls in progress finish on the old one:

```rust
node.adopt(graph, applications).await?;
```

If a factory fails, the current generation keeps serving. The new code must already be
compiled into your process, because Cellule does not load code at run time.

## Stop a node

```mermaid
stateDiagram-v2
    [*] --> Starting: Node start
    Starting --> Serving: recovered and listening
    Starting --> [*]: refused, with an error
    Serving --> Draining: your stop future ends
    Draining --> Stopped: report returned
    Serving --> Fenced: lease lost
    Serving --> Failed: a component failed
    Stopped --> [*]
    Fenced --> [*]
    Failed --> [*]
```

Your stop future returns a mode:

| Mode | Use it when | Effect |
| --- | --- | --- |
| `ShutdownMode::Handoff` | The node leaves the fleet | Releases its cells, so other nodes can take them at once |
| `ShutdownMode::Preserve` | The same node comes back with the same address and directory | Keeps its cells and local data. The cells are unavailable until it returns or its lease expires. |

Then check how it ended. A stop is clean only if every phase finished:

```rust
let NodeOutcome::Stopped(report) = outcome else {
    anyhow::bail!("node failed: {outcome:?}");
};
ensure!(
    report.ingress_drained
        && report.application_work_drained
        && report.cells_drained
        && report.pending_dispatches == 0
        && !report.drain_timed_out,
    "incomplete shutdown: {report:?}"
);
```

In a fleet, also check `log_quiesced` and `local_durability_closed`, as
[operations](17-operations.md#read-the-shutdown-report) does. An incomplete stop loses no
acknowledged write, but other nodes must recover the log before they take the cells.

| Outcome | It means | Do this |
| --- | --- | --- |
| `Stopped(report)` | You asked the node to stop | Read the report |
| `Cancelled` | The node was closed without a drain, for example by `cancel` | Start again. The node recovers first. |
| `Fenced` | It lost its lease and stopped serving at once | Exit, then start a new process |
| `CoreFailed`, `ReplicationFailed` | A part of the node failed | Log the error, exit, then start a new process |

## Avoid these mistakes

- **Dropping a `Node`.** It closes at once, without a drain or a durability proof. Call
  `shutdown` or `run_until`.
- **Ending a runtime early.** The stop limit covers the drain. Blocking work that has
  already started must still finish, so wait for the outcome.
- **Stopping Axum in the wrong order.** Call `ingress.close_admission()`, stop your
  server, then call `node.shutdown(mode)`. See
  [stop without losing work](design/http-hosting.md#stop-without-losing-work).
- **Spawning work outside Cellule.** A node reports only its own work. Supervise your own
  tasks, or use `Context::wait_until`.

Next: [configuration](11-configuration.md).
