<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Raft counter

Replicate two counters across three nodes, write through one node, and read your
write from another.

[Multi-Raft design](../../docs/design/multi-raft/README.md) · [Class and HTTP routes](counter.rs) · [Node setup](main.rs)

```text
                node 1        node 2        node 3
 Cellule HTTP    :9901         :9902         :9903
 Axum           :9911         :9912         :9913
                  |             |             |
                  +--- one group, three voters ---+
                     Counter:one   Counter:two
```

The example shows how to:

- declare a `RaftClass` with one command and one query
- send a command to any node, and let Cellule forward it to the group's leader
- retry a command without applying it twice
- pick a consistency level for each read

All three replicas share one process and one disk. Use the example to learn the
API, not to judge availability or speed.

## Run it

You need the Rust toolchain, OpenSSL, curl and jq. From the repository root:

```sh
mkdir -p examples/.cellule/raft-counter
openssl rand -hex 32 > examples/.cellule/raft-counter/http-token
cargo run -p cellule --bin cellule-raft-counter --locked -- \
  examples/.cellule/raft-counter \
  crates/cellule/transport/tcp/fixtures/ca.der \
  crates/cellule/transport/tcp/fixtures/server.der \
  crates/cellule/transport/tcp/fixtures/key.der \
  examples/.cellule/raft-counter/http-token
```

Wait for the line that starts with `Raft counter: native ports 9901`. The TLS files
and the signing keys are public development values. Never use them elsewhere.

## Try it

Add 7 through node 1, then read that version from node 2:

```sh
token=$(cat examples/.cellule/raft-counter/http-token)
command_id="$(openssl rand -hex 16):1"
retry_until_ms=$(python3 -c 'import time; print(int(time.time() * 1000) + 60000)')
add() {
  curl -sS -X POST "http://127.0.0.1:$1/counters/one?delta=$2" \
    -H "Authorization: Bearer $token" -H "x-command-id: $command_id" \
    -H "x-retry-until-ms: $retry_until_ms"
}
version=$(add 9901 7 | jq -r .version_token)
curl -sS http://127.0.0.1:9912/counters/one -H "Authorization: Bearer $token" \
  -H 'x-read-consistency: at-least' -H "x-min-version: $version" |
  jq -c '{value, sequence}'
add 9913 7 | jq -c '{value, durability}'
add 9901 8
```

On fresh state this prints:

```text
{"value":7,"sequence":2}
{"value":7,"durability":"quorum"}
CommandConflict
```

The second write repeats the same command through another node, so it returns the
stored receipt and the counter stays at 7. The third reuses the ID with a different
delta, so it is refused. Give the client's next command the suffix `:2`.

## Requests

| Header | On | Value |
| --- | --- | --- |
| `x-command-id` | POST, required | Client ID as 32 hex digits, a colon, then 1, 2, 3 and so on |
| `x-retry-until-ms` | POST, required | Unix time in milliseconds, at most ten minutes ahead |
| `x-write-durability` | POST | `quorum` (default), or `s3` to also wait for the archive |
| `x-read-consistency` | GET | `linearizable` (default), `linearizable-after`, `at-least` or `stale` |
| `x-min-version` | GET | The `version_token` for `at-least` or `linearizable-after` |
| `x-query-routing` | GET | `automatic` (default), `leader-preferred`, `follower-preferred`, `nearest-replica`, `least-loaded` or `adaptive` |

[counter.rs](counter.rs) parses these and the other read options.

| Status | Meaning | What to do |
| --- | --- | --- |
| 409 | Conflicting ID, skipped sequence number, expired receipt or wrong cell history | Do not repeat the request unchanged |
| 503 | Not ready, no quorum, or an unknown outcome | Retry with the same ID, delta and deadline |

A 503 body that starts with `Ambiguous` means that the command may have committed.
A new ID could then apply it twice.

## How it works

The leader runs `Increment` once, then replicates the changed SQLite pages and the
receipt. Followers apply pages and never run your code:

```rust
.command("Increment", [22; 32], move |context, input| {
    let delta = i64::from_be_bytes(input.try_into()?);
    let value: i64 = context
        .sql()
        .query_row("SELECT value FROM counter", [], |row| row.get(0))?;
    let value = value
        .checked_add(delta)
        .ok_or_else(|| anyhow::anyhow!("counter overflow"))?;
    context
        .sql()
        .execute("UPDATE counter SET value=?1", [value])?;
    Ok(value.to_be_bytes().to_vec())
})?
```

The two counters share a log and a leader. Each keeps its own database, receipts
and versions. [configuration.rs](configuration.rs) creates the group and enrolls
the cells on the first start.

## Stop and start again

Ctrl-C drains the nodes. Start again with the same directory to keep every counter,
receipt and version token. If the process reports an incomplete shutdown, keep the
directory and retry the original command IDs.

To start over, stop the example and delete the whole directory. It refuses to start
when `catalog.sqlite` is missing but the replica directories remain.

The drill checks all of this, including a restart, in a new directory:

```sh
cargo build -p cellule --bin cellule-raft-counter --locked
python3 examples/raft-counter/smoke.py target/debug/cellule-raft-counter \
  examples/.cellule/raft-counter-drill
```
