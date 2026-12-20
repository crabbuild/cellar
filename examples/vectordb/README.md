<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Vector search

Find the nearest vectors with a SQL query, inside one cell's database.

## Run it

```sh
cargo run -p cellar-main --bin cellar --locked -- \
  dev examples/vectordb/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

```sh
# The cell stores red, green and blue. Distances are shortened here.
curl -sS 'http://127.0.0.1:9876/vectors/palette?rgb=250,20,20'
# {"columns":["label","distance"],"rows":[["red",28.72],["green",343.69],["blue",343.69]]}

curl -sS 'http://127.0.0.1:9876/vectors/palette?rgb=20,20,250'
# {"columns":["label","distance"],"rows":[["blue",28.72],["red",343.69],["green",343.69]]}

# A bad color returns status 400.
curl -sS 'http://127.0.0.1:9876/vectors/palette?rgb=bad'
# {"error":"rgb must be three integers in 0..255"}
```

The two distant colors are equally far away, so their order can differ.

## The key code

Create a vector table, then ask for the three nearest rows, from [main.rs](main.rs):

```rust
tx.storage().sql(
    "CREATE VIRTUAL TABLE IF NOT EXISTS colors USING vec0(embedding float[3], label text)",
    &[],
)?;
```

```rust
let (columns, rows, _) = storage.sql(
    "SELECT label,distance FROM colors WHERE embedding MATCH vec_f32(?) AND k=3 ORDER BY distance",
    &[serde_json::json!(vector)],
)?;
```

## How it works

- `"compatibility_flags": ["sqlite_vec"]` in the [project file](project.json) turns
  the extension on. Without it, `vec0` does not exist.
- The first request creates the table and adds the colors in one transaction.
- Vectors are ordinary cell data. They commit with the cell's other rows, and they
  move with the cell.

## Adapt it

| Concern | Change |
| --- | --- |
| Embeddings | Compute them before the transaction. Store the model name with each vector, and rebuild the table when you change models. |
| Size | A query compares its vector with every row. Split large collections across cells, for example by tenant. |
| Upgrades | `sqlite-vec` is not at version 1.0. Test an upgrade against a copy of your data. |

Next: [storage and transactions](../../docs/06-storage-transactions.md).
