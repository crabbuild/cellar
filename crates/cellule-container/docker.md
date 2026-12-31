<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Docker and Podman provider

Run one container for each cell, on the node that owns the cell. This is the default
provider.

Status: **Implemented** · [Example](../../examples/native-container/README.md) · [Operation matrix](compatibility.md) · [Design](../../docs/design/containers.md) · [Code](../cellule/containers/mod.rs)

```mermaid
flowchart LR
    B["Fleet bucket"] -->|"Verified image archive"| N["Owner node"]
    C["Cell"] --> N
    N -->|"Engine API, Unix socket"| E["Docker or Podman"]
    E --> K["The cell's container"]
    K -->|"Public addresses only"| F["nftables fence"]
```

## When to choose it

| You need | Choose |
| --- | --- |
| Processes, terminals, HTTP, TCP, WebSockets, signals or interception | This provider |
| Stronger isolation for untrusted code | This provider, with the `runsc` runtime |
| Containers for shared Raft cell groups | The [fenced controller](controller.md) |
| Nodes without a container engine | A [hosted provider](README.md#choose-a-provider) |

## Declare a container

Add one `containers` entry for each cell class that needs one:

```json
{
  "primary": {
    "containers": [{
      "class_name": "Sandbox",
      "image": "Dockerfile",
      "instance_type": "basic",
      "max_instances": 20
    }]
  }
}
```

| Field | Default | Meaning |
| --- | --- | --- |
| `image` | Required | A Dockerfile path relative to the project, or an image reference |
| `instance_type` | `dev` | A name from [`instance_resources`](../cellule/containers/mod.rs), from `dev` (256 MiB) to `memory-4` (4 CPUs, 20 GiB). `standard-4` retains 4 CPUs and 12 GiB |
| `max_instances` | No limit | Exact on one node. Across the fleet it uses a recent sample, so it can briefly run over. |
| `runtime` | Engine's default | OCI runtime, such as `runsc`. A node without it fails the start. |
| `exposed_ports` | None | TCP ports that the image does not declare with `EXPOSE` |

Packaging builds or pulls the image and saves it with the deployment. Nodes load it
from the fleet bucket and never contact a registry.

## Configure the engine

`cellule dev` and a node started from the command line read the environment. They take
the socket from `DOCKER_HOST=unix://...`, then from the usual Docker, OrbStack and
Podman paths.

An [embedded host](../../docs/10-embedding.md) reads no environment. Pass the engine in
`NodeServices::containers`:

```rust,no_run
use cellule::sdk::ContainerEngineOptions;

fn engine(socket: std::path::PathBuf) -> anyhow::Result<ContainerEngineOptions> {
    Ok(ContainerEngineOptions {
        socket,
        namespace: Some("my-native-host".into()),
        runtime: None,
        dns: Vec::new(),
        capacity: Some(cellule::container::CapacityLimits::new(16, 24 * 1024 * 1024 * 1024)?),
        network_helper: None,
    })
}
```

| Option | Variable | Meaning |
| --- | --- | --- |
| `socket` | `DOCKER_HOST` | A Unix socket. TCP and TLS engines are not supported. |
| `namespace` | | Derived from the node by default. A restart removes every container in its namespace, so hosts that share an engine must not share one. |
| `runtime` | `CELLULE_CONTAINER_RUNTIME` | Default OCI runtime for every class |
| `dns` | `CELLULE_CONTAINER_DNS` | Resolvers, separated by commas |
| `capacity` | | Hard limits on instances and memory for this host |
| `network_helper` | | Required for [outbound interception](streams.md#intercept-outbound-http) |

A start that exceeds `capacity` fails with `CapacityExceeded` before it reaches the
engine, so you can retry it later.

## Network access

| From a container | Result |
| --- | --- |
| Public internet | Allowed only when `start` sets `enable_internet` |
| The node, private ranges and cloud metadata addresses | Always refused |
| Another container | Refused |

Cellule installs these rules on the host before the first start. If it cannot install
them, no container starts.

> On macOS, `enable_internet: false` is not enforced unless you configure the network
> helper. Cellule logs a warning. Test network isolation on Linux.

## Cleanup and recovery

| Event | The container |
| --- | --- |
| The cell is evicted while idle | Keeps running for the inactivity window (10 minutes by default). The next activation on the node reconnects to it. |
| Ownership moves, or the cell is reset | Is destroyed |
| The node restarts or shuts down | Is destroyed. A restarted node removes leftovers before it serves requests. |

The container's disk is temporary. Keep durable progress in the cell.

## Security

Access to the engine socket is equivalent to root on the engine's host. Give it only
to the Cellule process. Containers run without Linux capabilities, cannot gain
privileges, and have process, memory and CPU limits.

`runsc` adds a separate kernel boundary. It has differences to plan for: `/tmp` is
invisible to the file API, and a command that exhausts memory ends the whole container.
