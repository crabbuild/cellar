<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Streaming responses and WebSockets

Send a response in pieces, or keep a connection open in both directions.

A client never receives output that reveals a write before that write has its
durability proof. The rule covers every chunk and frame, not only the first one.

```mermaid
sequenceDiagram
    participant C as Client
    participant N as Cellule node
    participant H as Your handler
    C->>N: GET /events
    N->>H: Fetch invocation
    H->>H: Commit a write
    H->>N: Write a chunk
    Note over N: Wait for proof of that write
    N-->>C: Response head and chunk
    H->>N: Write the next chunk
    Note over N,H: The call returns when the stream has room
    N-->>C: Next chunk
    C--xN: Disconnect
    N--xH: Cancel the producer
```

## Choose a transport

| You need | Use | How your handler runs | Where |
| --- | --- | --- | --- |
| A large or gradual response | [Streaming response](#stream-a-response) | One invocation for the whole body | Application or cell |
| Progress or model tokens in a browser | [Server-sent events](#send-server-sent-events) | One invocation for the whole stream | Application or cell |
| A two-way session | [Regular WebSocket](#serve-a-regular-websocket) | Application: one invocation for the whole connection. Cell: one for each message, and the cell stays in memory. | Application or cell |
| Many connections that are mostly idle | [Hibernating WebSocket](#let-idle-connections-hibernate) | One invocation for each event. The cell can leave memory in between. | Cell |
| Events pushed from a cell group | [SSE session](#push-from-a-cell-group) | Any later invocation of the cell can send | Cell on a Raft cell group |

The [streaming example](../examples/streaming/README.md) runs the first four in
Rust, Python, JavaScript and TypeScript. Axum applications can return an ordinary
streaming body or `Sse`, as the
[Axum guide](../crates/cellule-axum/README.md#stream-a-response) shows.

## Stream a response

Create a pipe, register the producer with the invocation, and return the readable
side:

```rust
let pipe = IdentityTransformStream::new();
let writer = pipe.writable.get_writer()?;
let producer = context.clone();

context.wait_until_byte_stream(&pipe.readable, async move {
    for step in 1..=3 {
        producer
            .write_stream_chunk(&writer, format!("step {step}\n").into_bytes())
            .await?;
    }
    producer.finish_stream(&writer).await
})?;

let headers = Headers::from_pairs([("content-type", "text/plain")])?;
Ok(Output::Http(
    Response::from_byte_stream(200, &pipe.readable, &headers)?.into_http(&context)?,
))
```

In TypeScript and Python, pass an iterator of text or bytes:

```ts
return streamResponse(steps(), { headers: [["content-type", "text/plain"]] });
```

```python
return StreamingResponse(steps(), headers=[("content-type", "text/plain")])
```

Finish the stream explicitly. A Rust producer that returns without
`finish_stream` fails the body, so a client can tell a cut response from a complete
one. After the head is sent, an error also ends the body early, because the status
can no longer change.

## Send server-sent events

Server-sent events are a streaming response with a text format. In Rust, write the
records yourself and set the content type:

```rust
let event = format!("event: progress\nid: {step}\ndata: {{\"step\":{step}}}\n\n");
producer.write_stream_chunk(&writer, event.into_bytes()).await?;
```

The other languages have a helper that formats each record:

```ts
async function* progress() {
  for (let step = 1; step <= 3; step++) {
    yield sseEvent(JSON.stringify({ step }), { event: "progress", id: String(step) });
  }
}
return sseResponse(progress());
```

```python
async def progress():
    for step in range(1, 4):
        yield sse_event(json.dumps({"step": step}), event="progress", id=str(step))

return StreamingResponse.sse(progress())
```

An event ID is only a label. Cellule keeps no event log and does not act on
`Last-Event-ID`. If clients must resume, store the events in the cell or in an
[event stream](08-asynchronous-work.md), and read from the ID that the client
sends.

## Serve a regular WebSocket

An application handler accepts the socket, then reads from it inside the invocation
that opened it:

```rust
let pair = context.websocket_pair()?;
pair.server.accept(&context)?;
let socket = pair.server;
let consumer = context.clone();

context.wait_until(async move {
    loop {
        match socket.next(&consumer).await? {
            SocketEvent::Text(text) => socket.send_text(&consumer, text)?,
            SocketEvent::Binary(bytes) => socket.send_binary(&consumer, bytes)?,
            SocketEvent::Close(..) => return Ok(()),
            SocketEvent::Open(_) => {}
        }
    }
})?;

Ok(Output::Http(pair.client.into_response(&context, Vec::new())?))
```

```ts
const socket = await ctx.websocketPair();
await socket.accept();
return webSocketResponse(socket, {
  run: async socket => {
    for (;;) {
      const event = await socket.next();
      if (event.type === "close") return;
      if (event.type === "message") await socket.send(event.data);
    }
  },
});
```

Python has the same shape: `await ctx.websocket_pair()`, then
`WebSocketResponse(socket, run=echo)`. Returning from the loop ends the invocation
and closes the socket.

A cell that calls `accept` gets one invocation for each message instead, and it
stays in memory while the socket is open. Choose that only when the cell needs
in-memory state between messages.

## Let idle connections hibernate

The node keeps a hibernating connection open while the cell leaves memory. The next
message activates the cell again:

```mermaid
stateDiagram-v2
    [*] --> Active: accept_hibernating
    Active --> Hibernating: The cell is idle and leaves memory
    Hibernating --> Active: A message arrives with a new Context
    Active --> [*]: The connection closes
    Hibernating --> [*]: The connection closes
```

```rust
Invocation::Fetch(_) => {
    let pair = context.websocket_pair()?;
    pair.server.accept_hibernating(&context, vec!["echo".into()])?;
    Ok(Output::Http(pair.client.into_response(&context, Vec::new())?))
}
Invocation::WebSocketMessage { id, data } => {
    let socket = context.websocket(id)?;
    match data {
        Message::Text(text) => socket.send_text(&context, text)?,
        Message::Binary(bytes) => socket.send_binary(&context, bytes)?,
    }
    Ok(Output::Done)
}
```

Python and TypeScript cells implement `websocket_open`, `websocket_message` and
`websocket_close`. Register those events in the Rust host, because an export alone
receives nothing.

```ts
class Room {
  async fetch(_req: Request, ctx: Context) {
    const socket = await ctx.websocketPair();
    await socket.accept({ hibernating: true, tags: ["echo"] });
    return webSocketResponse(socket);
  }

  async websocket_message(event: WebSocketMessage, ctx: Context) {
    await ctx.websocket(event.id).send(event.data);
  }
}
```

```python
class Room:
    async def fetch(self, request, ctx):
        socket = await ctx.websocket_pair()
        await socket.accept(hibernating=True, tags=["echo"])
        return WebSocketResponse(socket)

    async def websocket_message(self, event, ctx):
        await ctx.websocket(event["id"]).send(event["data"])
```

Resolve the socket from its ID in every event. A saved context or socket has no
authority later.

| To | Rust `Context` or `WebSocket` | TypeScript | Python |
| --- | --- | --- | --- |
| List the cell's sockets by tag | `websockets(Some("echo"))` | `websockets("echo")` | `websockets("echo")` |
| Keep a value with one socket | `serialize_attachment` | `setAttachment` | `set_attachment` |
| Answer pings without waking the cell | `set_websocket_auto_response` | `setWebSocketAutoResponse` | `set_websocket_auto_response` |
| Open an outbound connection | `connect_websocket` | `connectWebSocket` | `connect_websocket` |

The [native WebSocket example](../examples/native-websocket/README.md) accepts both
kinds of socket and dials out from a cell.

## Forward a live response

Return a cell's response unchanged to pass its body or upgrade through. The cell
can be on another node:

```rust
let room = context.namespace("ROOMS")?.get_by_name(name);
Ok(Output::Http(room.fetch(&context, request).await?))
```

```ts
return ctx.cell("ROOMS", name).fetchStream(request(req.url, { headers: req.headers }));
```

```python
return await ctx.namespace("ROOMS").get_by_name(name).fetch_stream(request)
```

In TypeScript and Python, `fetch` collects the whole body first. Use `fetchStream`
or `fetch_stream` to forward. You can return that live response, read it with
`chunks()`, or release it with `cancel()`.

## Push from a cell group

A cell on a [Raft cell group](design/multi-raft/primitives.md) collects a streamed
body before it replies, so a plain stream is not live there. Open an SSE session
instead. Later invocations can send to it, and each event waits for the proof of
its own invocation:

```rust
let (session, response) = context.open_sse(vec!["room".into()])?;
session.send(&context, "welcome")?;
Ok(Output::Http(response))
```

Find it again with `context.sse_sessions(Some("room"))`. Enable the sessions with
`RaftClass::cell_sse` in Rust, or `Source::shared_cell_sse` for another language.
The client must send `Accept: text/event-stream`, as a browser `EventSource` does.
WebSockets on a cell group must hibernate.

## Plan for slow clients

| Direction | What happens |
| --- | --- |
| Response body | Each write waits until the client makes room. Keep one chunk in hand, not the whole result. |
| Socket input, application handler | Cellule stops reading from the network until `next` catches up. |
| Socket input, cell | Message handlers start in order. A handler that awaits can overlap the next one, so check your storage snapshot. |
| Socket output | `send` queues the frame and does not wait for the client. Limit your own fan-out. |
| Socket output, cell group | A client that stops reading is closed with code 1008. |

## Know when a connection ends

Connections never move between nodes. Clients must reconnect and read state again.

| Event | What happens |
| --- | --- |
| The client disconnects | Cellule cancels the producer and revokes its context. Committed writes stay. |
| A write cannot be proven durable | The body ends early, and every socket of that cell closes with 1011. |
| A message handler fails | Its socket closes with 1011. |
| The node is fenced, or crashes | Output stops at once. A direct connection drops without a close frame. One that another node forwards closes with 1012. |
| The node drains, or a cell group changes leader | Sockets close with 1012. Responses can finish within the shutdown budget. |
| A new deployment starts on the node | Hibernating sockets stay open. After `CELLULE_DEPLOY_MAX_AGE_S`, older requests are cancelled and regular sockets close with 1012. |

A node is fenced when it can no longer prove that it owns its cells. It sends nothing
more, so a client never receives output from an owner that was replaced.

A dropped connection says nothing about the last message that the client sent. Give
each command an ID, and save a receipt with its effect, so that a client can
[send it again safely](07-routing-rpc.md).

## Limits

- A long stream holds one invocation slot for its whole life. Size
  [admission](16-capacity-scaling.md) for the number of open streams.
- In Python and TypeScript, `max_body_bytes` bounds each chunk and frame, not the
  stream. Each chunk, `send` and `next` also counts against `max_operations`.
- Cancellation cannot stop a Node promise or a Python thread that your code
  started. Give that work its own timeout.
- WebSocket upgrades use HTTP/1.1. Reconnecting is the client's job.
- The [egress policy](14-security-tenancy.md) can refuse an outbound connection.
