<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Hibernating WebSocket room

Keep WebSocket connections open while the cell that serves them is out of memory.

## Run it

```sh
cargo run -p cellar-main --bin cellar --locked -- \
  dev examples/wsecho/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

```sh
# A built-in client connects to the room "client" and sends one message.
curl -sS http://127.0.0.1:9876/wsclient
# {"echo":"native Rust hello"}

# The message count is durable cell state.
curl -sS http://127.0.0.1:9876/rooms/client/state
# {"messages":1}
```

Or open `http://127.0.0.1:9876/hello` in a browser and use its console:

```js
const socket = new WebSocket("ws://127.0.0.1:9876/rooms/demo");
socket.onopen = () => socket.send("hello");
socket.onmessage = (event) => console.log(event.data); // hello
```

## The key code

The cell gives its side of the connection to the host, from [main.rs](main.rs):

```rust
let pair = context.websocket_pair()?;
pair.server
    .accept_hibernating(&context, vec!["room".into()])?;
Ok(Output::Http(
    pair.client.into_response(&context, Vec::new())?,
))
```

Each message then arrives as a new event with a socket ID:

```rust
let socket = context.websocket(id)?;
match data {
    Message::Text(text) => socket.send_text(&context, text)?,
    Message::Binary(bytes) => socket.send_binary(&context, bytes)?,
}
```

## How it works

```mermaid
sequenceDiagram
    participant B as Browser
    participant N as Cellar node
    participant R as Room cell
    B->>N: GET /rooms/demo with an upgrade
    N->>R: Fetch
    R-->>B: 101, the node keeps the socket
    Note over R: Idle, so the cell leaves memory
    B->>N: hello
    N->>R: Activate the cell and deliver the message
    Note over R: Commit the new count
    R-->>B: hello, once the count is durable
```

## Adapt it

| Concern | Change |
| --- | --- |
| Reconnects | A restart or a new owner closes every socket. Clients must reconnect and read the state again. |
| Broadcast | `context.websockets(Some("room"))` lists the sockets that have the tag. |
| Access | Authenticate the upgrade request and check its `Origin` before you accept. |

Next: [hibernating connections](../../docs/27-streaming-and-websockets.md#let-idle-connections-hibernate).
