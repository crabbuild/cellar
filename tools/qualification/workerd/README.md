<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Compare Cellule with workerd

Runs the same small programs on Cloudflare's open source
[workerd](https://github.com/cloudflare/workerd) runtime and on Cellule, then compares
the JSON that each one returns.

```mermaid
flowchart LR
    Cases[cases.mjs] --> Workerd[workerd]
    Cases --> JS[Cellule on Node.js and embedded V8]
    Native[Equivalent Rust and Python programs] --> Cellule[Cellule]
    Workerd --> Reference[reference.json]
    JS --> Compare[Compare]
    Cellule --> Compare
    Reference --> Compare
```

JavaScript runs through the
[Cloudflare facade](../../../packages/cellule-cloudflare/README.md). Rust and Python
repeat the storage cases with their own SDKs. Each case uses a new cell on a real node.

| What is compared | Rust | Python | Embedded V8 | Node.js |
| --- | --- | --- | --- | --- |
| Key-value reads, overwrites and deletes | Yes | Yes | Yes | Yes |
| SQL parameters, nulls and row order | Yes | Yes | Yes | Yes |
| Nested transactions and rollback | Yes | No | Yes | Yes |
| RPC function disposal and duplicates | No | No | Yes | Yes |
| Last message before a WebSocket closes | No | No | No | Yes |
| Stream cancellation | No | No | No | Yes |

This is a short list of risky behaviors, not a measure of API coverage.

## Check the reference

You need Node.js 24.13 or newer on macOS or Linux. This runs the real workerd and
confirms that it still gives the recorded answers.

```sh
npm ci --ignore-scripts --prefix tools/qualification/workerd
npm test --prefix tools/qualification/workerd
npm run check --prefix tools/qualification/workerd
```

## Compare Rust and Python

These read the recorded answers, so they need neither workerd nor Node.js.

```sh
cargo nextest run --locked -p cellule --test workerd_native \
  --test-threads=1 --success-output immediate
cargo test --locked -p cellule-python --features embed --test workerd_python
```

Each case prints one line:

```text
rust/sql-order matched [[1,"a'b"],[2,null]]
```

## Compare JavaScript

Bundle the cases first, and again after you edit them or the facade. The crate's
embedded V8 examples need their bundles too.

```sh
npm ci --ignore-scripts --prefix tools/javascript
for dir in examples/javascript examples/streaming examples/bindings; do
  npm ci --ignore-scripts --prefix "$dir"
  npm run --prefix "$dir" build
done
npm run build --prefix tools/qualification/workerd
cargo test --locked -p cellule-javascript --features embed,node \
  --test workerd_profiles -- --ignored --nocapture --test-threads=1
```

## Read a failure

| Message | Meaning |
| --- | --- |
| `<profile>/<case>: expected …, got …` | Cellule differs from workerd. Fix it, or record a reviewed difference |
| `changed or resolved divergence` | A recorded difference no longer matches. Review it again |
| `stale divergence` | workerd now gives Cellule's answer. Delete the entry |
| An `AssertionError` from `npm run check` | workerd, its configuration or a case changed. Review it before you record |
| A status code or a timeout | The case did not run. It cannot be recorded as a difference |

## Record a reviewed difference

Fix Cellule if you can. If the difference is intended, add Cellule's exact answer and
the reason to [divergences.json](divergences.json), which is `{}` when there are none.
The key is `profile/case`, where a profile is `rust`, `python`, `node` or `v8`:

```json
{
  "node/stream-cancel": {
    "actual": [["read", 7], ["done", true]],
    "reason": "Why this difference is intended"
  }
}
```

Keep the case in [profiles.json](profiles.json), so that the comparison still runs and
reports any further change.

## Add a case

1. Write it in [cases.mjs](cases.mjs) and list its profiles in `profiles.json`.
2. For Rust or Python, add the equivalent to
   [workerd_native.rs](../../../crates/cellule/tests/workerd_native.rs) or
   [workerd_python.py](../../../crates/cellule-python/tests/workerd_python.py).
3. Record the answer from workerd, then review the change to `reference.json`:

   ```sh
   node tools/qualification/workerd/runner.mjs --record
   ```

4. Run every comparison again.

The workerd version is pinned in [package.json](package.json), and its compatibility
date in [workerd.capnp](workerd.capnp). Change either one the same way: record, review,
compare.
