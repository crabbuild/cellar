<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Cell filesystem

Keep a text file inside a cell, and commit each append together with a counter and a
receipt. Every notebook name is a separate cell with its own files.

## Run it

```sh
cargo run -p cellule --bin cellule --locked -- \
  dev examples/filesystem/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

```sh
URL=http://127.0.0.1:9876/notebooks/alpha

curl -sS "$URL"
# {"entries":0,"file":null,"text":""}

# "inode" and "version" identify the stored file, shortened here.
curl -sS "$URL" -d '{"id":"first","text":"hello Rust"}'
# {"entries":1,"id":"first","inode":"...","size":11,"version":"..."}

# Sending the same entry again returns its receipt and appends nothing.
curl -sS "$URL" -d '{"id":"first","text":"hello Rust"}'
# {"entries":1,"id":"first","inode":"...","size":11,"version":"..."}

curl -sS "$URL"
# {"entries":1,"file":{"inode":"...","size":11,"version":"..."},"text":"hello Rust\n"}

# An ID that is used with other text returns status 409.
curl -sS "$URL" -d '{"id":"first","text":"changed"}'
# {"error":"id already belongs to different text"}

# Another name is another cell.
curl -sS http://127.0.0.1:9876/notebooks/beta
# {"entries":0,"file":null,"text":""}
```

Press Ctrl-C and run it again. The text and the receipts are still there.

## The key code

The class opts in when the host registers it, from [examples/main.rs](../main.rs):

```rust
.filesystem("Notebook", cellule::sdk::filesystem::Policy::default())?
```

`tx.fs()` then writes files inside the cell's transaction, from [main.rs](main.rs):

```rust
// This state write rolls back if any later file/receipt operation fails.
tx.put_json("entries", &json!(count + 1))?;
let file = tx.fs()?.open(
    PATH,
    OpenOptions::write_only()
        .create(true)
        .append(true)
        .mode(0o600),
)?;
file.write_all(&bytes)?;
let stat = file.fstat()?;
file.close()?;
```

## How it works

```mermaid
sequenceDiagram
    participant C as Client
    participant N as Notebook cell
    participant D as Its SQLite database
    C->>N: POST id and text
    N->>D: Begin a transaction
    alt The ID has a receipt
        D-->>N: The saved receipt
    else The ID is new
        N->>D: Add 1 to the count
        N->>D: Append the line to the file
        N->>D: Save the receipt
    end
    N->>D: Commit
    Note over N,D: Wait until the commit is durable
    N-->>C: 200, the receipt
```

A lost reply does not tell you whether the append committed. Send the same ID and text
again: you get the first receipt, and the text is never added twice.

## Adapt it

| Concern | Change |
| --- | --- |
| Other file operations | `context.fs()` and `tx.fs()` also have directories, positioned reads, rename and truncate. See the [filesystem API](../../crates/cellule/application/filesystem/README.md#choose-a-call). |
| Size | This example stops at 128 entries of up to 4,096 bytes. Set your own bounds, and keep them under the class's [filesystem limits](../../crates/cellule/application/filesystem/README.md#limits). |
| Large shared objects | Store them in [Blob](../blob/README.md), which streams and which other cells can read. |
| Programs that need real paths | Cell files have no mount. Copy them [into a container](../../crates/cellule-container/files.md). |

Check a change with the [focused smoke test](../README.md#find-your-way-around) and
`--example filesystem`.

Next: [storage and transactions](../../docs/06-storage-transactions.md) and the
[filesystem design](../../docs/design/filesystem.md).
