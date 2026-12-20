<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Router

Send requests to the right cell by deriving its name from the URL.

## Run it

```sh
cargo run -p cellar-main --bin cellar --locked -- \
  dev examples/router/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

```sh
curl -sS -X POST http://127.0.0.1:9876/router/alpha
# {"count":1}

# A second route leads to the same cell.
curl -sS http://127.0.0.1:9876/counters/alpha
# {"count":1}

curl -sS http://127.0.0.1:9876/router/beta
# {"count":0}
```

## The key code

The stateless handler checks the name and forwards the request, from
[counter/main.rs](../counter/main.rs):

```rust
let name = support::name(url.path().split('/').nth(2).unwrap_or_default())?;
// Requests under /rpc/ branch off here.
Ok(Output::Http(
    context
        .namespace("COUNTERS")?
        .get_by_name(name)
        .fetch(context, request)
        .await?,
))
```

## How it works

```text
 /router/alpha ───┐
                  ├──► COUNTERS.get_by_name("alpha") ──► cell alpha
 /counters/alpha ─┘
 /router/beta ───────► COUNTERS.get_by_name("beta") ───► cell beta
```

- The cell's identity is its class and its name. The URL that led there does not
  matter.
- `get_by_name` only builds a handle. Cellar finds the owner when you await `fetch`,
  on this node or another one.
- A handler reaches only the bindings that its [project file](project.json)
  declares. Any other name is an error.

## Adapt it

| Concern | Change |
| --- | --- |
| Identity | Derive the cell name from authenticated data, as in [multi-tenant accounts](../multi-tenant/README.md). |
| Stable names | Keep the rule that turns a business key into a cell name. A new rule leads to new, empty cells. |
| Lost replies | A timeout does not prove that the cell did nothing. Retry a mutation with the same command ID. |
| Cancellation | Use `fetch_with_signal`. A canceled call may still have committed. |

Next: [routing and RPC](../../docs/07-routing-rpc.md) and
[cell modeling](../../docs/04-cell-modeling.md).
