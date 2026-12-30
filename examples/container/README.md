<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Container

Put an HTTP server in a container for each cell, and forward requests to it.

[Processes, ports and streams](../../crates/cellule-container/streams.md) · [Local engine guide](../../crates/cellule-container/docker.md)

```mermaid
flowchart LR
    A["/sandboxes/alice/..."] --> CA["Cell: alice"]
    B["/sandboxes/bob/..."] --> CB["Cell: bob"]
    CA --> KA["alice's container, port 8080"]
    CB --> KB["bob's container, port 8080"]
```

## Run it

This example uses the [native-container](../native-container/README.md) project. Its
page covers Docker setup:

```sh
cargo run -p cellule --bin cellule --locked -- \
  dev examples/native-container/project.json
```

## Try it

When it prints `ready`, call two names from a second terminal:

```sh
curl -sS -w '\n' http://127.0.0.1:9876/sandboxes/alice/hello
# {"cell":"...","path":"/hello"}

curl -sS -w '\n' http://127.0.0.1:9876/sandboxes/bob/hello
# {"cell":"...","path":"/hello"}

curl -sS -w '\n' http://127.0.0.1:9876/sandboxes/alice/report/today
# {"cell":"...","path":"/report/today"}
```

Both requests for `alice` report the same `cell`, and `bob` has another. Each name has its
own process.

## The key code

The cell passes the request on, and returns the container's response. This is from
[main.rs](../native-container/main.rs):

```rust
let response = container
    .port(&context, 8080)?
    .fetch(
        &context,
        OutboundRequest {
            url: request.url,
            method: request.method,
            headers: request.headers,
            body: Some(request.body),
            redirect: Redirect::Manual,
        },
    )
    .await?;
Ok(Output::Http(response))
```

## How it works

- `fetch` goes to the container, whatever host the URL names. Cellule streams the
  response body to the client.
- A redirect goes back to the client. Cellule never follows one out of the container.
- `wait_ready` runs after the start, so no request arrives before the server listens.
- The port is not public. Only this cell can call it.

## Adapt it

| To | Use |
| --- | --- |
| Accept WebSockets | `port.upgrade_websocket`, as [streams](../../crates/cellule-container/streams.md) shows |
| Speak another protocol | `port.connect`, which opens a TCP connection |
| Save what the container produced | `context.storage()`, before you answer. The container's disk is temporary. |
| Reject a caller | Check the request in the gateway handler, before it reaches the cell |

Next: [run a command](../sandbox/README.md) in the same container.
