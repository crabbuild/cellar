<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Primitive coverage application

One application that uses SQL, KV, queues and event streams on three Raft voters. Tests
deploy it, break a node or lose a reply, and compare each answer with what must have
happened.

[All examples](../README.md) · [Test runner](../../tools/multi-raft/README.md#test-the-public-primitives) · [Primitives on Raft](../../docs/design/multi-raft/primitives.md) · [Application code](application.rs)

```text
 test driver
   ├─ POST /sdk/p0/write ─────► Probe cell ──┐
   ├─ POST /native/sql/write ─► handler ─────┼──► context.sql("DB0") ──► SQL cell
   └─ POST /axum/sql/write ───► Axum route ──┘                           on 3 voters
```

All three paths call the same function, so a difference between two replies points at
the path and not at the test. To learn the SDK, begin with a smaller example, such as
[raft-counter](../raft-counter/README.md).

## Run it without Docker

You need the `rustfs` server on your `PATH` and jq. Build the voter, the `cellule`
command and the test, then let the runner start three voters on loopback:

```sh
cargo build --locked -p cellule -p cellule-primitive-coverage \
  --bin cellule --bin cellule-primitive-coverage
test=$(cargo test --locked -p cellule --test native_cell_groups_primitives \
  --no-run --message-format json |
  jq -r 'select(.executable and .target.name == "native_cell_groups_primitives").executable')
python3 tools/multi-raft/primitive_runner.py run --platform development \
  --only sql-binding-retry-mmq1 --cli target/debug/cellule \
  --voter target/debug/cellule-primitive-coverage --test "$test" \
  --report "$HOME/cellule-campaigns/dev-1" --private "$HOME/cellule-campaigns/dev-1-private"
```

The runner prints one line for each case and a summary:

```text
{"execution": "sql-binding-retry-mmq1-1", "passed": true, "exit_code": 0, …}
{"executions": 1, "failed": 0, "platform": "development", "evidence": false}
```

`evidence` stays `false` here, because nothing limits the CPU or memory of these
processes. Use a development run to write a case, and the
[Docker platform](../../tools/multi-raft/README.md#test-the-public-primitives) to
qualify it.

## The key code

The test loses the reply of a write and sends the request again. The application makes
that safe with a key that commits in the same batch as the change:

```rust
let applied = database
    .batch(context, &[
        // Change the data only if this key is new.
        database.prepare(
            "INSERT INTO items(id, v) SELECT ?1, ?2
             WHERE NOT EXISTS (SELECT 1 FROM ops WHERE key = ?3)",
        ).bind_json([json!(id), json!(value), json!(key)])?,
        // Keep the result beside it.
        database.prepare(
            "INSERT INTO ops(key, result) VALUES(?1, ?2) ON CONFLICT(key) DO NOTHING",
        ).bind([BindValue::from(key.as_str()), BindValue::from(result.to_string())]),
        // Return the first result, for this call and for every repeat.
        database.prepare("SELECT result FROM ops WHERE key = ?1").bind([BindValue::from(key)]),
    ])
    .await?;
```

On the `/sdk` path the cell does this for you. The caller sends an `x-command-id`
header, and the receipt of that command holds the first result.

## How it works

| Status | Meaning | What the caller may do |
| --- | --- | --- |
| 200 | The result. It holds only values that a test can predict | Continue |
| 422 | The database refused, with a typed error | Correct the request |
| 503 | The outcome is unknown | Send the same request with the same key or command ID |

Each deployment tests one primitive. The probe cells and that primitive live in
namespaces of their own, with a Raft group each:

| Target | Bindings | Operations |
| --- | --- | --- |
| `sql` | `DB0`, `DB1` | [sql.rs](sql.rs) |
| `kv` | `KV0`, `KV1` | [kv.rs](kv.rs) |
| `queue` | Two queues and their dead-letter queues | [queue.rs](queue.rs) |
| `events` | Root cell queues, event streams and signed effects between cells | [cell_queue.rs](cell_queue.rs), [events.rs](events.rs), [streams.rs](streams.rs) |

Use `--entry cell-queue --scenario retry` for the root queue. The caller loses
the reply after enqueue commits, then repeats the same command on another voter.
A linearizable query checks the original receipt, attempt sequence, completed
business write and empty queues. With two cells, the test reuses the command
ID in the other cell with a different payload.

The [callback fixture](queue_callback.rs) stops a command between a committed
checkpoint and the final transaction. The runner can cancel the request or
kill its owner, then compare the recovered state and receipt. The archive
driver stops the execution's RustFS container and checks the queue and
business ledger in a separately replayed SQLite image.

A second listener belongs to the test. It creates cells, reports the state of each Raft
group and moves leadership. [`ingress.rs`](ingress.rs) lists its routes.

## Start a voter by hand

The runner writes one private JSON file for each voter, with its peers, its store and
the paths of its keys. [`configuration.rs`](configuration.rs) defines every field.

```sh
export CELLULE_PRIMITIVE_COVERAGE=/private/slot-0.json
cellule-primitive-coverage provision /private/provision    # Once, before any voter.
CELLULE_NODE=primitive-0 cellule-primitive-coverage --data-dir /private/slot-0 \
  --listen 127.0.0.1:8080 --internal-listen 127.0.0.1:8081 \
  --bucket s3://my-bucket/run/node --endpoint http://127.0.0.1:9000 --region us-east-1
```

| `mode` | Who creates the Raft groups |
| --- | --- |
| `unmanaged` | `provision`, from the configuration file |
| `managed` | The `cellule raft fleet` commands, through one voter's operator API |

## Add an operation

1. Write it once in the file of its primitive, and add its name to `OPERATIONS`.
2. Return only values that a caller can predict. Leave out times and node names.
3. Teach the driver in [`tests/support`](../../crates/cellule/tests/support) what must be
   true after a lost reply, a new leader and a restart.

## Limits

This is a test application. It uses the repository's public TLS fixtures and one bearer
token for everything, so never expose it.
