<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Repository service

Give every code repository its own cell and database, with issues, pull requests,
project boards, an activity log and commands that are safe to repeat.

```mermaid
flowchart LR
    client["Client"] --> router["Handler reads the repository name"]
    router -->|"/repos/alpha"| alpha["Cell alpha"]
    router -->|"/repos/beta"| beta["Cell beta"]
    alpha --> a[("Items, boards, activity, receipts")]
    beta --> b[("Items, boards, activity, receipts")]
```

## Run it

```sh
cargo run -p cellule --bin cellule --locked -- \
  dev examples/repository/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

You choose the `id` of each command:

```sh
REPO=http://127.0.0.1:9876/repos/alpha

curl -sS "$REPO/commands" \
  -d '{"id":"issue-1","command":{"type":"create_issue","title":"Fix pagination"}}'
# {"number":1}

curl -sS "$REPO/commands" \
  -d '{"id":"pr-1","command":{"type":"open_pull_request","title":"Add cursor","head":"pagination","base":"main"}}'
# {"number":2}

curl -sS "$REPO/commands" \
  -d '{"id":"board-1","command":{"type":"create_project","title":"Release"}}'
# {"number":1}

curl -sS "$REPO/commands" \
  -d '{"id":"card-1","command":{"type":"set_project_card","project":1,"item":2,"column":"doing"}}'
# {"column":"doing","item":2,"project":1}

curl -sS "$REPO/projects/1/cards"
# {"items":[{"column":"doing","kind":"pull_request","number":2,"title":"Add cursor"}],"next_after":null}

# Sending a command again returns its first result and changes nothing.
curl -sS "$REPO/commands" \
  -d '{"id":"issue-1","command":{"type":"create_issue","title":"Fix pagination"}}'
# {"number":1}

# Another repository is another cell, with its own numbers.
curl -sS http://127.0.0.1:9876/repos/beta/items
# {"items":[],"next_after":null}
```

## Requests

| Request | Returns |
| --- | --- |
| `POST /repos/NAME/commands` | The result of one command |
| `GET /repos/NAME/items` | Issues and pull requests, which share one sequence of numbers |
| `GET /repos/NAME/projects` | Project boards, with numbers of their own |
| `GET /repos/NAME/projects/N/cards` | The cards of one board |
| `GET /repos/NAME/activity` | What changed, oldest first |

Every list is paged. Pass `next_after` back as `?after=` to read the next page.

| Command | Fields |
| --- | --- |
| `create_issue` | `title`. Add `project` to put the issue on a board in the same transaction. |
| `open_pull_request` | `title`, `head` and `base` |
| `create_project` | `title` |
| `set_project_card` | `project`, `item`, and a `column`: `todo`, `doing` or `done` |

| Status | Meaning |
| --- | --- |
| 400 | The command is malformed, or a text is empty or longer than 256 bytes |
| 404 | The board or the item does not exist. Nothing changed. |
| 409 | The command ID belongs to a different command |
| 410 | The activity cursor is too old |

## The key code

The change, its activity event and its receipt commit together, trimmed from
[main.rs](main.rs):

```rust
let result = storage.tx(|tx| {
    if let Some(receipt) = tx.get_json(&key)? {
        let receipt: Receipt = serde_json::from_value(receipt)?;
        if receipt.digest != digest {
            return Err(support::reject(
                409,
                "command id already belongs to a different command",
            ));
        }
        return Ok(receipt.result);
    }
    let result = command.apply(tx)?;
    activity::append(tx, &id, kind, &result)?;
    tx.put_json(
        &key,
        &serde_json::to_value(Receipt {
            digest,
            result: result.clone(),
        })?,
    )?;
    Ok(result)
})?;
storage.sync().await?;
```

## How it works

- A lost reply does not tell you whether the command committed. Send the same command
  with the same ID, and you get its first result.
- The first command of a repository creates its [tables](schema.sql) in the same
  transaction, and a stored version says which tables exist.
- The [activity log](activity.rs) numbers its events from 1 and keeps only the newest
  ones. A receipt outlives its event.

To follow a repository, save `next_after` and poll `activity` with it. A 410 reply means
that events after your cursor are gone:

```json
{"error": "cursor_expired", "first_available": 3}
```

Page through the activity again without `after` to get a new cursor, then read the
lists again.

## Adapt it

| Concern | Change |
| --- | --- |
| Names | The name in the URL is the cell's name. Look up an ID that never changes instead, so that renaming a repository keeps its data. |
| Permissions | The example has no authentication. Authorize each read and each command. |
| Git data | A pull request stores branch names only. Objects and merges belong to your Git service. |
| Views across repositories | One cell cannot query another. Publish events with an [outbox](../transactional-outbox/README.md), and build the view from them. |
| Receipts | The example keeps all of them. Delete each one after your clients stop retrying. |

## Test it

The second script kills the owner, then checks that another node recovers the activity
and the receipts from the bucket:

```sh
cargo build --locked -p cellule --bin cellule --bin cellule-native-examples
python3 examples/focused_smoke.py --cellule target/debug/cellule --example repository
python3 examples/repository/recovery.py --cellule target/debug/cellule \
  --binary target/debug/cellule-native-examples
```

To measure writes to one busy repository, start the example and run:

```sh
python3 examples/repository/benchmark.py http://127.0.0.1:9876
```

It prints `writes_per_s`, `p50_ms`, `p95_ms` and `p99_ms` for each of three new
repositories.

Next:
[safe retries](../../docs/06-storage-transactions.md#make-a-command-safe-to-retry),
[schema changes](../../docs/06-storage-transactions.md#change-a-schema) and
[cell primitives](../../docs/design/cell-primitives.md).
