<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Native container

Give every name its own container, started on the first request and owned by a cell.

[Local engine guide](../../crates/cellule-container/docker.md) · [Container design](../../docs/design/containers.md) · [Integrations guide](../../docs/09-integrations.md)

```mermaid
sequenceDiagram
    participant U as curl
    participant G as Gateway handler
    participant S as Sandbox cell
    participant C as Container
    U->>G: GET /sandboxes/alice/hello
    G->>S: GET /hello, to the cell named alice
    opt The container is not running
        S->>C: Start it, and wait for port 8080
    end
    S->>C: GET /hello
    C-->>S: 200
    S-->>U: 200
```

## Run it

You need a running Docker or Podman engine, besides the
[common prerequisites](../README.md#run-an-example):

```sh
docker info

# Only if your Docker uses another socket, as Colima does.
export DOCKER_HOST="$(docker context inspect --format '{{.Endpoints.docker.Host}}')"

cargo run -p cellule --bin cellule --locked -- \
  dev examples/native-container/project.json
```

The first run also downloads Rust and Alpine images to build the container.

## Try it

When it prints `ready`, open a second terminal. The order of the JSON keys can differ:

```sh
curl -sS -w '\n' http://127.0.0.1:9876/sandboxes/alice/hello
# {"cell":"...","path":"/hello"}

# Another name has another container, so "cell" is different.
curl -sS -w '\n' http://127.0.0.1:9876/sandboxes/bob/hello
# {"cell":"...","path":"/hello"}

curl -sS -w '\n' -X POST http://127.0.0.1:9876/sandboxes/alice/exec
# {"exit_code":0,"stdout":"{\"tool\":\"native-rust\",\"ok\":true}\n","stderr":""}
```

The first request for each name takes longer, because it starts a container.

## The key code

The cell starts its container once, from [main.rs](main.rs):

```rust
let container = context.container()?;
{
    let _startup = self.startup.lock().await;
    if !container.running(&context)? {
        container.start(&context, StartOptions::default()).await?;
        container
            .port(&context, 8080)?
            .wait_ready(&context, std::time::Duration::from_secs(20))
            .await?;
    }
}
```

[project.json](project.json) names the class that gets a container, and its image:

```json
{
  "containers": [{"class_name": "Sandbox", "image": "Dockerfile", "instance_type": "basic"}]
}
```

## How it works

- The gateway handler takes the name out of `/sandboxes/NAME/PATH` and calls the
  `Sandbox` cell with that name.
- The lock matters. A second `start` would replace the container that the first request
  just started.
- [server.rs](server.rs) is the program in the container. It reports the cell ID that
  Cellule passed to it.
- [container](../container/README.md) looks closer at the HTTP calls, and
  [sandbox](../sandbox/README.md) at the command.

Ctrl-C stops the containers. Their files are lost, so keep progress in the cell's
storage. The images stay in your engine's cache.

## Adapt it

| To | Change |
| --- | --- |
| Run your own server | Edit the [Dockerfile](Dockerfile), and the port in `main.rs` |
| Give it more memory or CPU | `instance_type`, as the [engine guide](../../crates/cellule-container/docker.md#declare-a-container) lists |
| Let it reach the internet | `StartOptions { enable_internet: true, ..Default::default() }` |
| Stop it sooner when idle | Call `set_inactivity_timeout` after it starts |
| Run it on a hosted service | [Choose a provider](../../crates/cellule-container/README.md#choose-a-provider) |
