<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Files

Copy data into a running container and read results back. Every provider supports
these four calls.

[Container guide](README.md) · [Operation matrix](compatibility.md#what-the-image-needs) · [Code](files.rs)

```mermaid
flowchart LR
    A["Application"] -->|"write_file"| W["/workspace/input.csv"]
    W --> T["Command in the container"]
    T --> O["/workspace/report.json"]
    O -->|"read_file"| A
```

## Use it

The container must be running, and `/workspace` must exist in the image.

Python:

```python
async def report(ctx, rows: bytes) -> bytes:
    files = ctx.container
    await files.write_file("/workspace/input.csv", rows, mode=0o640)
    await files.exec_output(["/app/report"], max_bytes=4096)
    found = await files.stat_file("/workspace/report.json")
    return await files.read_file("/workspace/report.json", max_bytes=found.size)
```

JavaScript and TypeScript:

```ts
await ctx.container.writeFile("/workspace/input.csv", rows, { mode: 0o640 });
const report = await ctx.container.readFile("/workspace/report.json", 65536);
const entries = await ctx.container.listFiles("/workspace", {
  max_bytes: 65536,
  max_entries: 128,
});
```

Rust, with the local engine:

```rust
use cellule::sdk::{containers::FilePath, Context};

async fn round_trip(ctx: &Context, rows: Vec<u8>) -> anyhow::Result<Vec<u8>> {
    let container = ctx.container()?;
    let path = FilePath::new("/workspace/input.csv")?;
    container.write_file(ctx, path.clone(), rows, 0o640).await?;
    container.read_file(ctx, path, 65536).await
}
```

## Rules

| Topic | Behavior |
| --- | --- |
| Paths | Absolute UTF-8 paths, without `.`, `..`, empty segments or a trailing slash |
| Read | Returns a whole regular file, or fails when it is larger than `max_bytes` |
| Write | Creates or replaces a file in an existing directory. The mode has permission bits only, and defaults to `0o644`. |
| List | Returns direct children only. A listing over your limits fails instead of being cut short. |
| Metadata | `name`, `kind`, `size`, `mode`, `modified_ms` and `link_target`. The kind is `file`, `directory`, `symlink` or `other`. |
| Limits | The host's body limit for each call, and 4,096 entries for each listing. Some providers have [lower limits](compatibility.md). |

## Durability

- Files live on the container's temporary disk. They can outlast an event, but not the
  container. Save results that matter in the cell.
- A write is not atomic, and it is not part of the cell's transaction.
- A lost reply means that the write may have happened. Write the same content again, or
  check with `stat_file`.

## Local engine

The [local engine](docker.md) uses the engine's archive API, so the image needs no
shell or `tar`. Cellule never extracts an archive on the host.

A listing downloads the whole directory tree, although it returns only direct children.
List a directory with small contents, or raise `max_bytes`.
