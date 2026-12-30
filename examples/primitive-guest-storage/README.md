<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Guest storage on a quorum

One counter, written in JavaScript and in Python, that runs on three Raft voters. Tests
check that a lost reply, a repeated request and a new leader give the same answers in
Node, V8 and CPython.

[All examples](../README.md) · [JavaScript adapter](../../crates/cellule-javascript/README.md) · [Python adapter](../../crates/cellule-python/README.md) · [JavaScript code](app.mjs) · [Python code](app.py)

```text
 app.mjs ──► Node process, or V8 inside the voter ──┐
                                                    ├──► StorageProbe cell on 3 voters
 app.py  ──► CPython inside the voter ──────────────┘
```

## Run it

Each test starts three voters in one process and needs no Docker. For Node, put Node 24
or later on your `PATH`:

```sh
cargo nextest run --locked -p cellule-javascript \
  --features node --test primitive_guest_storage
```

For Python, use CPython 3.14 with a shared `libpython`:

```sh
PYO3_PYTHON="$(command -v python3.14)" cargo test --locked -p cellule-python \
  --features embed --test primitive_guest_storage -- \
  python_packaged_storage_survives_leader_transfer --exact
```

V8 needs the bundle first:

```sh
npm ci --prefix tools/javascript --ignore-scripts
npm ci --prefix examples/primitive-guest-storage --ignore-scripts
npm run --prefix examples/primitive-guest-storage build
CELLULE_PRIMITIVE_JAVASCRIPT_BUNDLE="$PWD/examples/primitive-guest-storage/app.bundle.js" \
  cargo nextest run --locked -p cellule-javascript --features embed \
  --test primitive_guest_storage --run-ignored only \
  -E 'test(=v8_bundled_storage_survives_leader_transfer)'
```

## What the test does

| Step | Request | Must answer |
| --- | --- | --- |
| Write through a node that does not lead | `{"id": "original", "delta": 2}` | The reply is dropped. Another voter reads `{"count": 2, "writes": 1}` |
| Move leadership, then write again | `{"id": "next", "delta": 4}` | `{"count": 6, "writes": 2}` |
| Repeat the first request | `{"id": "original", "delta": 2}` | Its first reply, `{"count": 2, "writes": 1}`, and no change |
| Use that ID for another change | `{"id": "original", "delta": 3}` | Status 409 |

## The key code

A handler reads, decides, and applies everything in one step. `checks` makes the step
fail if a value changed since it was read:

```js
const key = `operation/${id}`;
const recorded = await ctx.storage.read(key);
if (recorded.present) return jsonResponse(recorded.value.result); // Seen before.

const snapshot = await ctx.storage.read("count");
const result = { count: (snapshot.present ? snapshot.value : 0) + delta };
await ctx.storage.apply({
  checks: { count: snapshot, [key]: recorded },
  puts: { count: result.count, [key]: { delta, result } },
});
await ctx.storage.sql("INSERT INTO updates (id, delta) VALUES (?, ?)", [id, delta]);
await ctx.storage.sync(); // Wait until the voters have it.
```

Python has the same calls with its own names:

```python
recorded = await storage.read_json(key)
snapshot = await storage.read_json("count")
await storage.apply(
    checks={"count": snapshot, key: recorded},
    puts={"count": count, key: {"delta": delta, "result": result}},
)
await storage.sync()
```

## Run it in containers

The Docker campaign uses the same application with a separate process for each voter.
Build the image of one runtime, then run one case. The
[tool guide](../../tools/multi-raft/README.md) explains the VM:

```sh
revision=$(git rev-parse HEAD)
git archive "$revision" | docker --context colima-cellule-multi-raft build \
  --target primitive-node --build-arg SOURCE_REVISION="$revision" \
  -f tools/multi-raft/primitive.Dockerfile -t cellule-guest-node:my-checkout -
image=$(docker --context colima-cellule-multi-raft image inspect \
  cellule-guest-node:my-checkout --format '{{.Id}}')
python3 tools/multi-raft/primitive_runner.py run --platform docker \
  --entry javascript-cell-storage --scenario retry \
  --only javascript-cell-storage-retry-umq1 --probe node-storage --image "$image" \
  --colima-profile cellule-multi-raft --colima-home "$HOME/.colima" \
  --report "$HOME/cellule-campaigns/guest" --private "$HOME/cellule-campaigns/guest-private"
```

| Runtime | `--target` | `--entry` | `--probe` | Full retry case, instead of `--probe` |
| --- | --- | --- | --- | --- |
| Node | `primitive-node` | `javascript-cell-storage` | `node-storage` | `--node-storage-retry` |
| V8 | `primitive-v8` | `javascript-cell-storage` | `v8-storage` | `--v8-storage-retry` |
| CPython | `primitive-python` | `python-cell-storage` | `python-storage` | `--python-storage-retry` |

`primitive_guest_lifecycle_probe.py` kills the voter that runs a handler while the
handler waits. It takes the same image, with `--runtime Node`, `V8` or `CPython`.

## How a voter trusts its guest

Each voter binds the guest when you build it, and refuses to start if a file differs:

| Voter | Fixed at build time | Guide |
| --- | --- | --- |
| [`node_voter.rs`](node_voter.rs) | `CELLULE_NODE_INVENTORY` names Node and every file | [Package Node](../../crates/cellule-javascript/README.md) |
| [`v8_voter.rs`](v8_voter.rs) | `CELLULE_PRIMITIVE_V8_BUNDLE_SHA256` is the digest of `app.bundle.js` | [JavaScript tools](../../tools/javascript/README.md) |
| [`python_voter.rs`](python_voter.rs) | `CELLULE_PYTHON_INVENTORY` names CPython and every file | [Python tools](../../tools/python/README.md) |

## Adapt it

Keep the pattern in your own handlers: store the reply under the caller's operation ID,
in the same step as the change. Then any client may repeat a request after a timeout.
The [JavaScript](../javascript/README.md) and [Python](../python/README.md) examples
start smaller.
