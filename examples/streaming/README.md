<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Streaming and WebSockets in four languages

Stream events and echo WebSocket messages, with the same application in Rust,
JavaScript, TypeScript and Python.

[Streaming guide](../../docs/27-streaming-and-websockets.md) · [Rust](main.rs) · [JavaScript](app.js) · [TypeScript](app.ts) · [Python](app.py)

```mermaid
flowchart LR
    browser["Browser"] -->|"GET /events"| app["Application"]
    browser <-->|"WebSocket /ws"| app
    browser <-->|"WebSocket /rooms/demo/ws"| app
    app <-->|"Forwards the connection"| room["Room cell: demo"]
```

## Run it

Start with Rust, which needs no other runtime:

```sh
cargo run --locked -p cellar-main --bin cellar -- dev examples/streaming/project-rust.json --no-watch
```

## Try it

When it prints `ready`, open `http://127.0.0.1:9876` to send messages by hand. Or use a
second terminal, where the check needs Node 24 or later:

```sh
curl -N http://127.0.0.1:9876/events
# event: progress
# id: 1
# data: {"step":1}
#
# ...two more steps, then "event: done"

node examples/streaming/check.mjs http://127.0.0.1:9876
# PASS SSE progress, worker/cell text and binary echo, durable message count

curl http://127.0.0.1:9876/rooms/demo/state
# {"messages":2}
```

Stop the server with Ctrl-C and start it again. The count is still there, and clients have
to reconnect. Add `--clean` to start from zero.

## What each route shows

| Route | Shows | Rust | TypeScript | Python |
| --- | --- | --- | --- | --- |
| `/events` | A response that arrives in pieces | `wait_until_byte_stream` | `sseResponse` | `StreamingResponse.sse` |
| `/ws` | A socket that the application serves | `accept`, then `next` | `webSocketResponse` with `run` | `WebSocketResponse` with `run` |
| `/rooms/demo/ws` | A socket that hibernates in a cell | `accept_hibernating` | `accept({ hibernating: true })` | `accept(hibernating=True)` |
| `/rooms/demo/state` | State that outlives the socket | `get_json` | `storage.read` | `storage.read_json` |

## How it works

- The application returns the room's response unchanged, so the WebSocket upgrade passes
  through it to the cell.
- A room saves its message count before it echoes. The echo leaves the node only after that
  write has its durability proof.
- While a room's socket is idle, the cell can leave memory. Each message arrives with a new
  context, and the handler finds the socket by its ID.
- Each producer step waits until the client has room. A disconnect cancels the producer.
- A room answers the sender only. To broadcast, list the cell's sockets by tag.

## Run it in another language

Stop the first server, or add `--port` to use both.

### JavaScript on Node.js

```sh
npm ci --prefix examples/streaming --ignore-scripts
export CELLAR_NODE_ENTRY="$PWD/examples/streaming/app.js"
export CELLAR_NODE_EXECUTABLE="$(command -v node)"
cargo run --locked -p cellar-main --bin cellar -- dev examples/streaming/project-node.json --no-watch
```

### TypeScript on embedded V8

```sh
npm ci --prefix tools/javascript --ignore-scripts
npm ci --prefix examples/streaming --ignore-scripts
npm run --prefix examples/streaming build
cargo run --locked -p cellar-main --bin cellar -- dev examples/streaming/project-javascript.json --no-watch
```

The same build writes `dist/app.js`. Set `CELLAR_NODE_ENTRY` to it and use
`project-node.json` to run TypeScript on Node.js.

### Python

You need the [CPython 3.14 setup](../python/README.md):

```sh
export PYO3_PYTHON="$(command -v python3.14)"
cargo run --locked -p cellar-main --bin cellar -- dev examples/streaming/project-python.json --no-watch
```

## Test it

This starts a server on private storage, runs the check, restarts the server and checks the
count again:

```sh
cargo build --locked -p cellar-main --bin cellar
python3 examples/streaming/smoke.py --cellar target/debug/cellar --backend rust
# PASS rust: network streams, socket frames, restart and shutdown
```

Add `--backend node-js`, `node-ts`, `v8` or `python` once you have prepared that language.
