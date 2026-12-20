<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# SQL database

Store rows in a SQL database that many handlers can share, with bound parameters.

## Run it

```sh
cargo run -p cellar-main --bin cellar --locked -- \
  dev examples/sql/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

```sh
# "meta" holds the timing and row counts, shortened here.
curl -sS http://127.0.0.1:9876/sql -d '{"message":"hello Rust"}'
# {"meta":{...},"results":[{"id":1,"message":"hello Rust"}],"success":true}

curl -sS http://127.0.0.1:9876/sql
# {"meta":{...},"results":[{"id":1,"message":"hello Rust"}],"success":true}

# An empty message returns status 400.
curl -sS http://127.0.0.1:9876/sql -d '{"message":""}'
# {"error":"message must be 1..4096 bytes"}
```

## The key code

Prepare a statement, bind its values, then run it, from [main.rs](main.rs):

```rust
let database = context.sql("DB")?;
database
    .prepare("INSERT INTO guestbook(message) VALUES (?)")
    .bind_json([serde_json::json!(message)])?
    .run(context)
    .await?;

let rows = database
    .prepare("SELECT id, message FROM guestbook ORDER BY id DESC LIMIT 100")
    .all(context)
    .await?;
```

## How it works

- `DB` is a binding in the [project file](project.json). Its database lives in a cell
  of its own, and every binding with the same `database_id` opens it.
- A bound value is never read as SQL, so a message cannot change the query.
- Each call commits by itself. `batch` runs several statements in one transaction.

## Adapt it

| Concern | Change |
| --- | --- |
| Schema changes | Use [migrations](../../docs/06-storage-transactions.md#change-a-schema). This example creates its table on each request to stay small. |
| Retries | A lost reply can hide a committed insert. Store a command ID in a unique column, and ignore a repeat. |
| Data of one cell | Use `storage.sql` inside the cell, so the rows commit with its other state. |
| Hot databases | One database has one writer. Split it by tenant or entity. |

Next: [storage and transactions](../../docs/06-storage-transactions.md).
