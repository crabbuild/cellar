<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Key-value storage

Share small values between handlers through a KV namespace, with expiry and paged
listing.

## Run it

```sh
cargo run -p cellar-main --bin cellar --locked -- \
  dev examples/kv/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

```sh
curl -sS -X PUT http://127.0.0.1:9876/kv/demo -d 'hello KV'
# {"stored":"demo","ttl_seconds":60}

curl -sS http://127.0.0.1:9876/kv/demo
# hello KV

curl -sS http://127.0.0.1:9876/kv
# {"complete":true,"cursor":null,"keys":["demo"]}

# The key disappears after a minute, or when you delete it.
curl -sS -X DELETE http://127.0.0.1:9876/kv/demo
# deleted
```

Reading a missing key returns status 404.

## The key code

A write can carry an expiry and metadata, from [main.rs](main.rs):

```rust
let bytes = support::bytes(context, request).await?;
namespace
    .put_bytes(
        context,
        key,
        bytes,
        PutOptions {
            expiration_ttl: Some(60.0),
            metadata: Some(serde_json::json!({ "example": "rust" })),
            ..Default::default()
        },
    )
    .await?;
```

## How it works

- The [project file](project.json) binds the namespace as `KV`, and the handler opens
  it with `context.kv("KV")`.
- Every application that binds the same namespace `id` shares its keys.
- A read that follows a write sees it. There is no cache to wait for.
- `list` returns one page. When `complete` is `false`, pass `cursor` back as
  `/kv?cursor=...` to read the next page.

## Adapt it

| Concern | Change |
| --- | --- |
| Data that changes together | Use [cell storage](../counter/README.md). Each KV call commits by itself. |
| Expiry | Choose a TTL of at least 60 seconds. The default limits refuse a shorter one. |
| Sizes | [`KvLimits`](../../crates/cellar/application/limits.rs) bounds keys, values, metadata and pages. Put large objects in [Blob](../blob/README.md). |
| Tenants | Check the caller, and put the tenant in the key. |

Next: [shared KV, SQL and Blob](../../docs/06-storage-transactions.md#use-shared-kv-sql-and-blob).
