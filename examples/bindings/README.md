<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Bindings in four languages

Reach cells through configured names, with the same application in Rust, JavaScript,
TypeScript and Python.

[Cell modeling](../../docs/04-cell-modeling.md) · [Rust](main.rs) · [JavaScript](app.js) · [TypeScript](app.ts) · [Python](app.py)

```mermaid
flowchart LR
    carts["CARTS"] --> cart["Class Cart"]
    cart --> maya["Cell 42"]
    cart --> leo["Cell 43"]
    a["COUNTERS"] --> c["Class Counter"]
    b["COUNTER_ALIAS"] --> c
    o["OTHER_COUNTERS"] --> d["Class OtherCounter"]
    c --> c1["Cell demo"]
    c --> c2["Cell beta"]
    d --> d1["Cell demo"]
```

A binding names a class, and the class and the cell name select one cell. Each cell on the
right has its own database.

## Run it

Start with Rust, which needs no other runtime:

```sh
cargo run --locked -p cellar-main --bin cellar -- dev examples/bindings/project-rust.json --no-watch
```

## Shopping cart

Maya’s phone and laptop both send requests to `Cart/42`. The router selects
the `CARTS` binding and uses `42` as the cell name. Leo’s `Cart/43` has
its own SQLite database.

```sh
curl -fsS -w '\n' -X POST http://127.0.0.1:9876/carts/42/book
curl -fsS http://127.0.0.1:9876/carts/43
```

With fresh data, Maya gets `{"book":1,"mug":0}` and Leo gets `{"book":0,"mug":0}`.
Stop the server with Ctrl-C and repeat the startup command in the same directory.

```sh
curl -fsS http://127.0.0.1:9876/carts/42
echo
curl -fsS -X POST http://127.0.0.1:9876/carts/42/mug
```

The first response still contains the book. The second adds a mug.
Each POST adds one item. Use GET to read without changing the cart.

## Try it

When it prints `ready`, open a second terminal. `POST` adds one, and `GET` reads:

```sh
# Two bindings reach the same cell.
curl -X POST http://127.0.0.1:9876/bindings/COUNTERS/demo
# "class":"Counter", "name":"demo", "count":1
curl -X POST http://127.0.0.1:9876/bindings/COUNTER_ALIAS/demo
# "class":"Counter", "name":"demo", "count":2

# Another name is another cell.
curl http://127.0.0.1:9876/bindings/COUNTERS/beta
# "class":"Counter", "name":"beta", "count":0

# So is the same name in another class.
curl http://127.0.0.1:9876/bindings/OTHER_COUNTERS/demo
# "class":"OtherCounter", "name":"demo", "count":0
```

Each response is a JSON object that also has the cell's `scope`, its permanent identity. Stop
the server with Ctrl-C and start it again: the counts are still there. Add `--clean` to start
from zero.

## The key code

[project-rust.json](project-rust.json) maps each binding to a class:

```json
{
  "bindings": [
    { "type": "durable_object_namespace", "name": "CARTS", "class_name": "Cart" },
    { "type": "durable_object_namespace", "name": "COUNTERS", "class_name": "Counter" },
    { "type": "durable_object_namespace", "name": "COUNTER_ALIAS", "class_name": "Counter" },
    { "type": "durable_object_namespace", "name": "OTHER_COUNTERS", "class_name": "OtherCounter" }
  ]
}
```

The handler uses the binding, never the class:

```rust
let namespace = context.namespace(binding)?;
let cell = namespace.get_by_name(name);
Ok(Output::Http(cell.fetch(&context, request).await?))
```

| TypeScript and JavaScript | Python |
| --- | --- |
| `ctx.cell(binding, name).fetch(request(url))` | `ctx.namespace(binding).get_by_name(name).fetch(request)` |

## How it works

- A cell's identity comes from the script name, the class and the cell name. The binding name
  and the application version are not part of it.
- To see a binding move, stop the server, set `class_name` of `COUNTER_ALIAS` to
  `OtherCounter`, and start it again. The alias then reads the other counter. No data moves.
- Rust increments inside one transaction. The other languages send a checked batch, and return
  409 if another request changed the count first.
- A repeated `POST` adds one again. If a response is lost, the count may or may not have
  changed. Real commands should carry an [operation ID](../../docs/07-routing-rpc.md).
- The router reserves `CARTS` for the cart routes. Only the three counter bindings are
  available under `/bindings`. This demo has no authentication. Check cart ownership in a real app.

## Run it in another language

Stop the first server, or add `--port` to use both. Each project file has its own local state.

### JavaScript on Node.js

You need Node 24 or later:

```sh
npm ci --prefix examples/bindings --ignore-scripts
export CELLAR_NODE_ENTRY="$PWD/examples/bindings/app.js"
export CELLAR_NODE_EXECUTABLE="$(command -v node)"
cargo run --locked -p cellar-main --bin cellar -- dev examples/bindings/project-node.json --no-watch
```

### TypeScript on embedded V8

```sh
npm ci --prefix tools/javascript --ignore-scripts
npm ci --prefix examples/bindings --ignore-scripts
npm run --prefix examples/bindings build
cargo run --locked -p cellar-main --bin cellar -- dev examples/bindings/project-javascript.json --no-watch
```

The same build writes `dist/app.js`. Set `CELLAR_NODE_ENTRY` to it and use `project-node.json` to
run TypeScript on Node.js.

### Python

You need the [CPython 3.14 setup](../python/README.md):

```sh
export PYO3_PYTHON="$(command -v python3.14)"
cargo run --locked -p cellar-main --bin cellar -- dev examples/bindings/project-python.json --no-watch
```

## Test it

Check the server that is running, with concurrent increments and invalid routes:

```sh
python3 examples/bindings/check.py http://127.0.0.1:9876
```

Or start private servers, restart them and move the alias:

```sh
cargo build --locked -p cellar-main --bin cellar
python3 examples/bindings/smoke.py --cellar target/debug/cellar --backend rust
```

Add `--backend node-js`, `node-ts`, `v8` or `python` once you have prepared that language.
