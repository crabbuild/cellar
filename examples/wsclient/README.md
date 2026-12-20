<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# WebSocket client

Open a WebSocket from a handler, to one of your own cells or to another server.

## Run it

```sh
cargo run -p cellar-main --bin cellar --locked -- \
  dev examples/wsclient/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

The handler connects to its own `ROOMS` cell, sends a message and returns the echo:

```sh
curl -sS http://127.0.0.1:9876/wsclient
# {"echo":"native Rust hello"}
```

To dial another server, stop the example and start the
[WebSocket room](../wsecho/README.md) on port 9876. Then run this one beside it:

```sh
echo 'WEBSOCKET_PEER=ws://127.0.0.1:9876/rooms/outbound' > examples/wsclient/.dev.vars
cargo run -p cellar-main --bin cellar --locked -- \
  dev examples/wsclient/project.json --port 9877
```

```sh
curl -sS http://127.0.0.1:9877/wsclient/outbound
# {"echo":"native Rust hello"}

# The other server counted the message.
curl -sS http://127.0.0.1:9876/rooms/outbound/state
# {"messages":1}
```

Git ignores `.dev.vars`. Without it, `/wsclient/outbound` returns status 400.

## The key code

After the connection opens, one loop serves both cases, from
[wsecho/main.rs](../wsecho/main.rs):

```rust
socket.send_text(context, "native Rust hello")?;
loop {
    match socket.next(context).await? {
        SocketEvent::Text(text) => {
            socket.close(context, 1000, "done")?;
            return support::json(context, serde_json::json!({ "echo": text }));
        }
        SocketEvent::Close(..) => bail!("peer closed before echo"),
        _ => {}
    }
}
```

## How it works

- `context.connect_websocket(peer, protocols)` dials a URL. A worker that you load with
  [`Outbound::Deny`](../facets/README.md#adapt-it) cannot.
- `context.accept_websocket(&mut response)` takes over the upgrade that a cell
  returned.
- The socket lives only as long as the request that opened it, plus its background
  work.

## Adapt it

| Concern | Change |
| --- | --- |
| Long connections | Dial from a cell. It receives each message as an event and stays in memory. See [native WebSocket](../native-websocket/README.md). |
| Lost connections | Reconnect yourself, and send a message ID so that the peer can ignore repeats. |
| User-supplied URLs | Allow only known hosts, and restrict egress for the whole node. |

Next: [streaming and WebSockets](../../docs/27-streaming-and-websockets.md).
