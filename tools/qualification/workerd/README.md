<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Comparing Cellar with workerd

`cases.mjs` runs as a Worker against a fresh SQLite-backed Durable Object and
as a Cellar application through the Cloudflare compatibility facade. Rust and
Python use their own SDKs to exercise the same storage operations. All four
Cellar hosts start real nodes and compare JSON responses at public HTTP ingress.
Each case uses a separate cell. The test checks shutdown even on a mismatch.

| Observation | Native Rust | Python | Embedded V8 | Node.js |
| --- | --- | --- | --- | --- |
| Missing, nested JSON, overwrite with zero and delete | Yes | Yes | Yes | Yes |
| SQL parameters, null and ordered rows | Yes | Yes | Yes | Yes |
| Nested synchronous commit and rollback | Yes | — | Yes | Yes |
| Callable disposal and retention through a duplicate | — | — | Yes | Yes |
| Last message before WebSocket close code and reason | — | — | — | Yes |
| Reader cancellation reason, completion and lock release | — | — | — | Yes |

A dash means outside the selected profile. Only the Node profile exercises web
globals here. The stream case checks guest Web Streams behavior, independent of
host transport cancellation. This is a focused corpus, not an API coverage score.

## Reproduce

Use Node 24.13 or newer on macOS or Linux. Run from the repository root
with the [qualified Rust and Python environment](../../../docs/19-testing-qualification.md).
The Python test uses the embedded free-threaded interpreter.

```sh
# Cargo also builds the SDK example binaries with embedded JS bundles.
npm ci --ignore-scripts --prefix tools/javascript
for dir in examples/javascript examples/streaming examples/bindings; do
  npm ci --ignore-scripts --prefix "$dir"
  npm run --prefix "$dir" build
done
npm ci --ignore-scripts --prefix tools/qualification/workerd
npm test --prefix tools/qualification/workerd
npm run check --prefix tools/qualification/workerd
npm run build --prefix tools/qualification/workerd
cargo nextest run --locked -p cellar-main --test workerd_native --test-threads=1 --success-output immediate
cargo test --locked -p cellar-python --features embed --test workerd_python
cargo nextest run --locked -p cellar-javascript --features embed,node --test workerd_profiles --run-ignored only --test-threads=1 --success-output immediate
```

The JavaScript workflow installs the locked reference binary, reproduces its
transcripts, builds both bundles and runs the JavaScript comparisons. Rebuild
after editing the fixtures or facade. The native and Python campaigns use the
reviewed JSON directly and require no JavaScript engine.

## Change the corpus

Keep the exact workerd version in `package.json` and its lockfile. The
compatibility date lives in `workerd.capnp`. The reference records the runtime
version, the SHA-256 digest of the case module, configuration and profile matrix in order,
and every observed result. Normal checks cannot rewrite it.

1. Edit the fixture and declare participants in `profiles.json`. Implement
   equivalent SDK operations in the Rust and Python fixtures when applicable.
2. Run `node tools/qualification/workerd/runner.mjs --record` only for an
   intentional update. Review the reference diff and rerun all checks.
3. Keep supported cases in the matrix when a discrepancy is found. Document a
   reviewed difference in `divergences.json` under `profile/case` with its
   exact `actual` JSON and a nonempty `reason`. Changed or resolved differences
   fail until reviewed. Transport errors and failed status codes always fail.
