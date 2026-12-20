<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Counter

Keep one durable count for each name, and change it in a transaction.

## Run it

```sh
cargo run -p cellar-main --bin cellar --locked -- \
  dev examples/counter/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

```sh
curl -sS -X POST http://127.0.0.1:9876/counters/alpha
# {"count":1}

curl -sS -X POST http://127.0.0.1:9876/counters/alpha
# {"count":2}

# Another name is another cell, with its own database.
curl -sS http://127.0.0.1:9876/counters/beta
# {"count":0}
```

Stop the server with Ctrl-C, start it again, and read `alpha`: the count is still
there. Add `--clean` to the command to start from zero.

## The key code

The cell checks, changes and records in one transaction, from [main.rs](main.rs):

```rust
storage.transaction_sync(|tx| {
    let mut count = tx.get_json("count")?.and_then(|v| v.as_u64()).unwrap_or(0);
    let duplicate = match &key {
        Some(key) => tx.get_json(key)?.is_some(),
        None => false,
    };
    if !duplicate {
        count = count
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("counter overflow"))?;
        tx.put_json("count", &serde_json::json!(count))?;
        if let Some(key) = &key {
            tx.put_json(key, &serde_json::json!(true))?;
        }
    }
    Ok(count)
})?
```

## How it works

- The `COUNTERS` binding finds the cell for a name. The same name always reaches
  the same cell.
- An error or a panic inside the callback rolls back every change.
- `key` comes from the `increment_once` method. The [cron](../cron/README.md),
  [queue](../queues/README.md) and [outbox](../transactional-outbox/README.md)
  examples call it, so a repeated delivery counts once.
- A GET reads one value, so it needs no transaction.

## Adapt it

| Concern | Change |
| --- | --- |
| Retries | A plain POST has no key, so retrying a lost reply can count twice. [Give each command an ID](../../docs/06-storage-transactions.md#make-a-command-safe-to-retry) and save its result with the change. |
| Identity | Anyone can change any name. Authenticate the caller, then derive the name, as in [multi-tenant accounts](../multi-tenant/README.md). |
| Growth | Nothing deletes the `seen:` keys. Remove them after your retry window. |

Next: [storage and transactions](../../docs/06-storage-transactions.md) and
[cell modeling](../../docs/04-cell-modeling.md).
