<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Blob storage

Store, read and delete objects in a bucket, from a handler that needs no cell.

## Run it

```sh
cargo run -p cellar-main --bin cellar --locked -- \
  dev examples/blob/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

```sh
# The reply describes the stored object, shortened here.
curl -sS -X PUT http://127.0.0.1:9876/blobs/demo -d 'hello Blob'
# {"object":{...,"key":"demo",...,"size":10,...}}

curl -sS http://127.0.0.1:9876/blobs/demo
# hello Blob

curl -sS -X DELETE http://127.0.0.1:9876/blobs/demo
# deleted

# A missing object returns status 404.
curl -sS http://127.0.0.1:9876/blobs/demo
# missing object
```

## The key code

A read has three outcomes, and the body streams to the client, from
[main.rs](main.rs):

```rust
match bucket.get(context, key, GetOptions::default()).await? {
    GetResult::Body(body) => Ok(Output::Http(body.into_response(
        context,
        200,
        Vec::new(),
    )?)),
    GetResult::Missing => support::text(context, 404, "missing object"),
    GetResult::Unmet(_) => support::text(context, 412, "condition failed"),
}
```

## How it works

- `context.blob("BLOBS")` opens the bucket that the [project file](project.json)
  binds. `dev` keeps its objects in the local state directory.
- `put` returns the object's key, size, version and ETag.
- `GetOptions` can ask for a byte range, or set a condition. `Unmet` means that the
  condition did not hold.

## Adapt it

| Concern | Change |
| --- | --- |
| Large uploads | This example collects at most 64 KiB. Stream with `put_stream`, or [upload in parts](../../crates/cellar/application/blob/README.md). |
| Concurrent writers | Set `only_if` in `WriteOptions`, so an outdated writer cannot overwrite a newer object. |
| References in cells | Blob and SQLite commit separately. Store the object under a unique key first, then commit the reference. Expect unreferenced objects after a crash. |
| Access | Check the caller before you build the key. |

Next: [shared KV, SQL and Blob](../../docs/06-storage-transactions.md#use-shared-kv-sql-and-blob).
