<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# WebSocket ownership in Rust

Compare a WebSocket that one handler owns with one that belongs to a hibernating cell.

[Streaming guide](../../docs/27-streaming-and-websockets.md) · [WebSocket room](../wsecho/README.md) · [WebSocket client](../wsclient/README.md)

```mermaid
flowchart LR
    worker["curl /bind/worker"] --> h["Handler acts as the client"]
    cell["curl /bind/cell"] --> h
    h <-->|"Open for one invocation"| a["Application endpoint"]
    h <-->|"Open while the cell sleeps"| r["EchoRoom cell"]
```

Both ends of each connection run in this process, so `curl` is all you need.

## Run it

The host requires the address of a WebSocket server, even for the local routes below:

```sh
CELLAR_WEBSOCKET_PEER=ws://127.0.0.1:9876 \
  cargo run --locked -p cellar-main --bin cellar -- \
  dev examples/native-websocket/project.json --no-watch
```

## Try it

When it prints `ready`, open a second terminal. The order of the JSON keys can differ:

```sh
curl http://127.0.0.1:9876/bind/worker
# {"close":[4001,"complete",true],"messages":["worker greeting","reply:client hello",[0,128,255]]}

curl http://127.0.0.1:9876/bind/cell
# {"close":[4001,"complete",true],"messages":["room greeting","reply:client hello",[0,128,255]]}

# What the room saved. "owner" names the node.
curl http://127.0.0.1:9876/room-state
# {"close":4001,"owner":"...","received":[0,128,255]}
```

Stop the server with Ctrl-C and start it again: the room's state is still there, but its
connection is not. Add `--clean` to start from zero.

## The key code

The handler takes the connection out of the cell's response, then reads from it. This is
shortened from [main.rs](main.rs):

```rust
let mut response = context.namespace("ROOMS")?.get_by_name("shared")
    .fetch(&context, upgrade_request())
    .await?;
let socket = context.accept_websocket(&mut response).await?;

socket.send_text(&context, "client hello")?;
while let SocketEvent::Text(text) = socket.next(&context).await? {
    messages.push(text);
}
```

## How it works

- For `/bind/worker`, the endpoint calls `accept` and loops on `next` in its own invocation.
  The connection ends with that invocation.
- For `/bind/cell`, `EchoRoom` calls `accept_hibernating`. It gets one invocation for each
  message, saves the bytes, replies and closes with code 4001.
- `accept_websocket` works once for each response. To forward a connection to the client
  instead, return the response unchanged.
- `/echo`, `/decline` and `/cells/<name>/connect` open connections to
  `CELLAR_WEBSOCKET_PEER`. Point it at another server before you call them, because this host
  would dial itself.
