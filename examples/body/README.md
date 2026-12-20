<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Request and response bodies

Collect a small body under your own limit, or stream a large one straight through.

## Run it

```sh
cargo run -p cellar-main --bin cellar --locked -- \
  dev examples/body/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

```sh
curl -sS http://127.0.0.1:9876/body --data-binary 'hello body'
# hello body

# This handler refuses more than 64 KiB with status 413.
head -c 100000 /dev/zero | curl -sS http://127.0.0.1:9876/body --data-binary @-
# {"error":"example request limit is 64 KiB"}

# The streaming route passes the same bytes through.
head -c 100000 /dev/zero | curl -sS http://127.0.0.1:9876/body/stream --data-binary @- | wc -c
# 100000
```

## The key code

The streaming route returns the request body as the response, from
[main.rs](main.rs):

```rust
// No collection: preserve transport backpressure and cancellation.
return Ok(Output::Http(
    Response::streaming(
        200,
        context.take_body(request.body)?,
        vec![("content-type".into(), "application/octet-stream".into())],
    )
    .into_http(context)?,
));
```

The other route counts bytes as they arrive, from [support/mod.rs](../support/mod.rs):

```rust
while let Some(chunk) = stream.next().await {
    let chunk = chunk.map_err(anyhow::Error::msg)?;
    if chunk.len() > 64 * 1024 - bytes.len() {
        return Err(reject(413, "example request limit is 64 KiB"));
    }
    bytes.extend(chunk);
}
```

## How it works

| | `/body` | `/body/stream` |
| --- | --- | --- |
| In memory | The whole body | A few chunks |
| A slow reader | Changes nothing. The body has already arrived | Slows the upload down |
| Use it when | You must parse or check the whole body | You pass bytes along |

## Adapt it

| Concern | Change |
| --- | --- |
| Limits | Set a limit for each route, as `/body` does. `CELLAR_MAX_REQUEST_BODY_BYTES` caps every request to the node. |
| Uploads | Give the stream to [Blob](../blob/README.md) with `put_stream`. |
| Errors in mid-stream | The status line is already sent. The client sees a broken body, so check its length or digest. |

Next: [streaming and WebSockets](../../docs/27-streaming-and-websockets.md).
