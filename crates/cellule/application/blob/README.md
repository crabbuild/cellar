<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Blob API

Store large objects in a bucket, from any handler.

Objects live outside the cell. They commit separately from its SQLite database, so
save the reference in the cell after the object exists:

```mermaid
sequenceDiagram
    participant H as Handler
    participant C as Cell SQLite
    participant B as Bucket
    Note over H,C: Earlier writes must be proven first
    H->>B: Put the object under a unique key
    B-->>H: Object with size, version and ETag
    H->>C: Commit the key and checksum
    Note over H,B: A crash in between leaves an unused object, never a broken reference
```

## Start here

Bind a bucket in the project file, then use it by that name:

```rust
use cellule::sdk::blob::{GetOptions, GetResult, WriteOptions};

let bucket = context.blob("BLOBS")?;
let object = bucket.put(context, key, bytes, WriteOptions::default()).await?;

match bucket.get(context, key, GetOptions::default()).await? {
    GetResult::Body(body) => Ok(Output::Http(body.into_response(context, 200, Vec::new())?)),
    GetResult::Missing => support::text(context, 404, "missing object"),
    GetResult::Unmet(_) => support::text(context, 412, "condition failed"),
}
```

The [Blob example](../../../../examples/blob/README.md) is this code as a complete
application.

## Choose a call

| You want to | Call |
| --- | --- |
| Write bytes that you already hold | `put` |
| Write a stream without collecting it | `put_stream` |
| Read all of an object, or a range | `get` with `GetOptions` |
| Read only its metadata | `head` |
| List keys in pages | `list` with `ListOptions` |
| Remove up to 1,000 keys | `delete` |
| Upload in parts within one process | `create_multipart` |
| Upload in parts across restarts | `create_resumable_multipart` |

Set `only_if` to refuse a write or read when the object has changed. This upload
succeeds only if the key is new, and checks the content on the way in:

```rust
let options = blob::WriteOptions {
    checksums: [(Algorithm::Sha256, Checksum::Hex(checksum.clone()))].into(),
    only_if: Some(blob::Conditional {
        etag_does_not_match: Some("*".into()),
        ..Default::default()
    }),
    ..Default::default()
};
let object = bucket.put_stream(context, &key, stream, options).await?;
```

`put` and `put_stream` return `None` when the condition does not hold.

## Upload in parts

| | `create_multipart` | `create_resumable_multipart` |
| --- | --- | --- |
| Lives in | The node that created it | The bucket's backend |
| Survives a restart | No | Yes, by key and upload ID |
| Part order | Written from 1 upward. A part that arrives early waits in memory. | Any order, numbered 1 to 10,000 without gaps |
| Replace a part | While it waits for an earlier part | Until you complete the upload |
| Left idle | Aborted after an hour | Expires if the [backend](#backends) has a deadline |
| Conditions and checksums | Refused | Refused |
| Available on | Every backend | Backends that [support it](#backends) |

Save the upload ID and each part's receipt in cell state, so a later event can finish
the upload:

```rust
let bucket = ctx.blob("BACKUPS")?;
anyhow::ensure!(bucket.supports_resumable_multipart()?);
let upload = bucket
    .create_resumable_multipart(ctx, "backup.zst", WriteOptions::default())
    .await?;
let first = upload.upload_part(ctx, 1, b"backup bytes".to_vec()).await?;

// In a later event, from the saved upload ID and receipt:
let resumed = bucket.resume_resumable_multipart("backup.zst", upload.upload_id())?;
let object = resumed.complete(ctx, &[first]).await?;
```

```mermaid
stateDiagram-v2
    [*] --> Open: create
    Open --> Open: upload or replace a part
    Open --> Published: complete with every receipt
    Open --> Aborted: abort
    Open --> Expired: deadline passes
    Published --> [*]: readers see the whole object
    Aborted --> [*]: the old object stays
    Expired --> [*]: the old object stays
```

- Dropping a handle does not abort the upload. Call `abort`, or let it expire.
- `resume_resumable_multipart` checks only the form of the ID. The next call finds out
  whether the upload still exists.
- For a part too large to hold in memory, call `begin_part` with its exact length and
  `write` it in chunks of at most 64 KiB. Check `supports_streamed_parts()` first.

## When a call fails

| What happened | What to do |
| --- | --- |
| An error from `put` or `delete` | The change may have happened. Read the object before you decide. |
| An error from `complete` | The object may be published. Compare `head` with what you expect, and do not repeat `complete` blindly. Keep a resumable upload's ID until you know. |
| An error from `Multipart::complete` | As above, and Cellule aborts that upload. Start a new one if the object is missing. |
| `PartRefused` | Cellule refused the part before any I/O. Correct it, or wait for capacity. |
| An error from `ResumablePart::write` | Discard that part and begin it again. Never continue it. |
| A lost reply from `create_resumable_multipart` | You never learn the ID. The upload holds space until it expires. |

## Backends

| Backend | Resumable uploads | Abandoned uploads |
| --- | --- | --- |
| Local development store | Yes | Expire by host policy |
| S3, GCS and Azure | No. `create_resumable_multipart` refuses. | Add a bucket rule that removes incomplete uploads. Never let a rule expire whole objects. |
| Your own client | If it implements [`ResumableMultipartStore`](../../storage/object/multipart.rs) | Your client's job |

Expiry in the local store is fixed when an upload is created. A later policy does not
extend it:

```rust
let bucket = open_dev_with_multipart_policy(
    Path::new("objects.sqlite"),
    MultipartMaintenancePolicy {
        upload_ttl: Some(Duration::from_secs(24 * 60 * 60)),
        ..Default::default()
    },
)?;
```

## Rules and limits

- Every write waits until the cell's earlier writes are proven durable.
- A backup of the cell does not include its objects. Use bucket versioning, or keys
  that you never overwrite, when an old reference must stay readable.
- A class hosted on Raft must declare each bucket in its native configuration.
- An embedding host installs its store once, with `configure_blob_store`, before it
  admits work. A second store is refused.
- Keys have 1 to 1,024 bytes. [`BlobLimits`](../limits.rs) bounds list pages, waiting
  parts and temporary files.

## Code and tests

[API](mod.rs) · [resumable uploads](resumable.rs) · [storage backends](../../storage/object/multipart.rs) · [tests](../../tests/native_blob.rs) · [Workers R2 compatibility](../../../../packages/cellule-cloudflare/r2.md)

```sh
cargo test --locked -p cellule --test native_blob -- --test-threads=1
```
