<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# cellule-native

Values, codecs and web primitives that Cellule's runtime and language adapters share:
structured values, RPC envelopes, hashing, compression, streams, URLs and forms.

They work on plain Rust values, without a node, a cell or a JavaScript engine.
Applications reach them through [`cellule::sdk`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule/README.md).

![Caller-owned Rust values pass through native primitives to owned results; the host separately supplies runtime authority.](https://raw.githubusercontent.com/crabbuild/cellule/v0.4.1/docs/diagrams/native-primitives.svg)

## Use a primitive

Compress and hash a text in chunks, then read it back. From
[examples/primitives.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-native/examples/primitives.rs):

```rust
let mut compressor = CompressionStream::new("gzip", false).unwrap();
let mut compressed = Vec::new();
let mut digest = DigestStream::new(HashAlgorithm::Sha256.into());
for chunk in source.as_bytes().chunks(7) {
    digest.update(chunk);
    compressed.extend(compressor.push(chunk)?);
}
compressed.extend(compressor.finish()?);
let decoded = transform("gunzip", &compressed)?;
assert_eq!(decoded, source.as_bytes());
```

```sh
cargo run -p cellule-native --example primitives --locked
```

The program also matches a URL pattern and round-trips a multipart form. It needs no
bucket and no running application.

## Find a module

| Module | Provides |
| --- | --- |
| [`cell_id`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-native/cell_id.rs) | Cell IDs, derived from a namespace and a name |
| [`clone`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-native/clone/mod.rs) | Structured values: graphs, cycles, typed buffers and dates |
| [`rpc`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-native/rpc.rs) | The envelope that carries a result or a remote error |
| [`json`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-native/json.rs), [`sql`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-native/sql/mod.rs) | Conversion to JSON and to SQL parameters |
| [`streams`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-native/streams.rs), [`web`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-native/web/mod.rs) | Byte streams, URLs, headers, forms, abort signals and events |
| [`encoding`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-native/encoding.rs), [`compression`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-native/compression.rs), [`crypto`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-native/crypto.rs) | Text encodings, compression, hashes, keys and signatures |
| [`call_order`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-native/call_order.rs), [`event_context`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-native/event_context.rs) | The order of calls, and the state of one event |

## What belongs here

| Here | In the host, not here |
| --- | --- |
| Turn bytes into values and back | Decide who may read a cell |
| Enforce size and depth limits that the caller passes in | Choose those limits |
| Keep state in a value that the caller owns and drops | Track tasks, invocations and shutdown |
| Return an error for malformed input | Retry, route or prove durability |

## Change it safely

- **Treat every input as untrusted.** Return an error, and never panic on bad bytes.
- **Encoded values outlive the process.** Cells store structured values, and nodes send
  them to each other. A change to the encoding in `clone`, `cell_id` or `rpc` can make
  stored data unreadable or address another cell.
- **Keep two failures apart:** a remote error that was decoded correctly, and a response
  that could not be decoded.
- **Reuse the envelope.** Call `encode_rpc`, `decode_rpc` and `decode_rpc_result` from the
  SDK instead of adding another format.
- **Add no JavaScript engine**, directly or through a dependency.

## Test it

```sh
cargo nextest run -p cellule-native --locked
cargo test -p cellule-native --doc --locked
python3 tools/check_native_dependencies.py
```

A change to an encoding, an identity or an error envelope also needs the
[SDK integration tests](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/19-testing-qualification.md), because the Python and
JavaScript adapters read the same bytes.

[Routing and RPC](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/07-routing-rpc.md) and
[integrations](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/09-integrations.md) show these values from the application's
side.
