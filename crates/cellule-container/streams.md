<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Processes, ports and streams

Talk to a running container: follow a process, call a server inside it, and route its
outbound HTTP through your application.

[Container guide](README.md) · [Operation matrix](compatibility.md) · [Files](files.md) · [Streaming to clients](../../docs/27-streaming-and-websockets.md)

## Choose a call

| You need | Python | JavaScript, TypeScript |
| --- | --- | --- |
| The output of a short command | `exec_output` | `execOutput` |
| Live output, stdin or a terminal | `exec` | `exec` |
| A complete HTTP response | `port(n).fetch` | `port(n).fetch` |
| A large or endless HTTP response | `port(n).fetch_stream` | `port(n).fetchStream` |
| A raw TCP connection | `port(n).connect` | `port(n).connect` |
| A WebSocket | `port(n).connect_websocket` | `port(n).connectWebSocket` |

Rust has the same calls on [`Container`, `Port` and `Exec`](../cellule/application/containers/mod.rs).

## Follow a process

Read stdout and stderr while you wait. A process blocks when its output fills a pipe
that nobody reads.

```python
import asyncio

async def drain(read):
    data = b""
    while chunk := await read():
        data += chunk
    return data

async def count_words(ctx, text: bytes):
    process = await ctx.container.exec(["wc", "-w"])
    try:
        await process.write(text)
        await process.close_stdin()
        return await asyncio.gather(
            drain(process.read_stdout),
            drain(process.read_stderr),
            process.wait(),
        )
    finally:
        await process.release()
```

- An empty chunk is the end of stdout or stderr.
- `release` closes the streams and leaves the process running. Use `kill` to stop it.
- `exec_output` gives the command no input. It kills the command and fails when the
  output passes your limit.

### Terminals

Check `exec_pty` in `capabilities()` first. The local engine needs Docker API 1.42 or
later.

```ts
const shell = await ctx.container.exec({
  cmd: ["sh"],
  pty: { cols: 80, rows: 24 },
});
await shell.resize(132, 40);
await shell.write(new TextEncoder().encode("make test\n"));
```

A terminal merges stderr into stdout and can change line endings. Use ordinary pipes
for binary data.

## Stream an HTTP response

```ts
const response = await ctx.container.port(3000).fetchStream({
  url: "http://container/events",
  method: "GET",
  headers: [],
  body: "",
});
try {
  for await (const bytes of response.chunks()) {
    consume(bytes);
  }
} finally {
  await response.cancel();
}
```

| Rule | Detail |
| --- | --- |
| Pace | Cellule reads the next chunk only when you ask for it |
| Size | Each chunk fits the host's body limit. The total has no limit. |
| End | `read()` returns `null` or `None`. An empty chunk is ordinary data. |
| Reading | Use either `read()` or `chunks()`, once |
| Requests | The request body is sent whole. Uploads do not stream. |
| Redirects | Returned to you, never followed |

## Open a socket

```python
from cellule import Response

async def greet(ctx):
    chat = await ctx.container.port(8080).connect_websocket("ws://container/chat")
    if isinstance(chat, Response):
        return chat  # The server declined the upgrade.
    await chat.send_text("hello")
    event = await chat.receive()
    await chat.close()
    return Response.json({"type": event["type"]})
```

`connect()` opens raw TCP. Its `read`, `write`, `close_write` and `close` methods use
bytes, and an empty read is the end.

## Handles and cancellation

Processes, sockets and response streams are handles. Each one belongs to the event that
opened it.

| What happens | Result |
| --- | --- |
| The event ends | Its handles close. No other event can use them. |
| The container stops or restarts | Old handles are refused |
| You cancel before Cellule sends the call | `Cancelled`, outcome `not_committed` |
| You cancel later, or the reply is lost | Outcome `unknown`. The container may have acted on it, and Cellule never repeats it. |

To cancel, pass `{ signal }` to `fetch` or `fetchStream` in JavaScript, or call
`Session::execute_with_signal` in Rust.

## Intercept outbound HTTP

Send requests that leave the container to a service or entrypoint in your application.
Only the local engine supports this, and you must turn it on.

```mermaid
sequenceDiagram
    participant C as Container
    participant E as Network helper
    participant H as Cellule host
    participant S as Your service
    C->>E: GET http://api.example.test
    E->>H: Request and its original destination
    Note over H: Check that this node still owns the cell
    H->>S: fetch
    S-->>H: Response
    H-->>C: Streamed response
```

### Turn it on

1. [Build the helper image](../cellule-egress/README.md#build-the-helper-image). Cellule
   does not publish one.
2. Configure the helper in your Rust host:

   ```rust
   use cellule::sdk::{ContainerHttpsInterceptionOptions, ContainerNetworkHelperOptions};

   fn helper(image: String) -> anyhow::Result<ContainerNetworkHelperOptions> {
       Ok(ContainerNetworkHelperOptions::new(
           image, // The full sha256: ID of the image.
           "/opt/cellule-egress/bin/cellule-egress".into(),
           "1.1.1.1:53".parse()?,
       )
       .with_https_interception(ContainerHttpsInterceptionOptions::public_web_roots()?))
   }
   ```

3. Pass it as `network_helper` in the [engine options](docker.md#configure-the-engine),
   and set `runtime` to `runc`.
4. Select `Native.with_http_interception()` as the provider, or
   `Native.with_https_interception()` for both protocols.

### Add a route

`API` is a service binding that your project declares:

| Language | Call |
| --- | --- |
| Rust | `ctx.container()?.intercept_outbound_http(&ctx, "*.example.test", &ctx.service("API")?).await?` |
| Python | `await ctx.container.intercept_outbound_http("*.example.test", "API")` |
| JavaScript, TypeScript | `await ctx.container.interceptOutboundHttp("*.example.test", "API")` |

| Rule | Detail |
| --- | --- |
| Targets | A host name, wildcard, IP address or CIDR range. `None` matches all HTTP, and `"*"` matches all HTTPS. |
| Order | The first match wins. A repeated target replaces its route and keeps its place. |
| Lifetime | Until the container stops. The event that added the route can end. |
| Ownership | Cellule checks it again for every request |
| Failure | The container gets a 502, or a closed stream after the response started. Nothing is repeated. |
| Other traffic | Goes straight out, under the container's network policy |
| Limits | Ports 80 and 443, or the port that an address names. HTTP/1.1, without upgrades or trailers. 128 entries, and a host name uses two. |

For HTTPS, call `intercept_outbound_https`. Each run gets its own certificate authority,
and its private key never leaves the host. Tell clients in the container to trust
`/etc/cloudflare/certs/cloudflare-containers-ca.crt`, for example with
`NODE_EXTRA_CA_CERTS` or `REQUESTS_CA_BUNDLE`.
