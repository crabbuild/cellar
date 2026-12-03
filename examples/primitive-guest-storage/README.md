<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Guest storage on quorum

The JavaScript application loads as a Node ES module or an embedded V8 bundle.
The Python application loads as a module embedded in the CPython host. Their
public HTTP route addresses a `StorageProbe` cell by name. Each cell
records a checked storage update and a SQL row in one invocation. Repeating an
operation ID with the same increment returns its original result, and reusing
it with a different increment returns HTTP 409.

The [common RF3 exercise](../../crates/cellar-javascript/tests/support/primitive_guest_storage.rs)
sends writes to two cells through a follower and checks their state after
transferring leadership. It uses native ingress, the materialized image form,
quorum durability, and a development object store.

## JavaScript

Run the Node fixture from the repository root with Node on `PATH`.

```sh
cargo nextest run --locked --config build.incremental=true -p cellar-javascript \
  --features node --test primitive_guest_storage
```

The fixture stages the Node module and the SDK files it imports. To build and
exercise the V8 artifact, use the same locked SDK dependency and the repository's
TypeScript checker and bundler.

```sh
npm ci --prefix tools/javascript --ignore-scripts
npm ci --prefix examples/primitive-guest-storage --ignore-scripts
npm run --prefix examples/primitive-guest-storage build
CELLAR_PRIMITIVE_JAVASCRIPT_BUNDLE="$PWD/examples/primitive-guest-storage/app.bundle.js" \
  cargo nextest run --locked --config build.incremental=true -p cellar-javascript \
  --features embed --test primitive_guest_storage --run-ignored only
```

## Python

Use CPython 3.14 with a shared libpython. The [Python fixture](../../crates/cellar-python/tests/primitive_guest_storage.rs)
embeds `app.py` and loads Cellar's bundled SDK. It has no application wheels to
install. Use `cargo test` so the fixture can initialize CPython on its main thread.

```sh
PYO3_PYTHON="$(command -v python3.14)" \
  cargo test --locked --config build.incremental=true -p cellar-python \
  --features embed --test primitive_guest_storage -- \
  python_packaged_storage_survives_leader_transfer --exact
```

## Physical runner

Stage the Node storage package from the current Git commit into a runner
report directory.

```sh
python3 tools/multi-raft/primitive_runner.py stage-guest \
  --entry javascript-cell-storage --report /absolute/report
```

The command writes `binaries/javascript/application.tar` and its application
role manifest, `binaries/javascript/application.json`. The manifest records the
commit and the archive hash. The final report verifier checks the archive's
runtime files against the verified inputs for that commit and requires a
separate voter executable for the Node storage case.

### Packaged Node voter

The [Node voter example](node_voter.rs) serves one unmanaged `StorageProbe`
namespace. It uses the ordinary native daemon and Raft startup APIs. The same
[initializer](schema.sql) is compiled into this voter and the development
fixture. Set `CELLAR_NODE_INVENTORY` when building to a [Node runtime inventory](../../crates/cellar-javascript/README.md)
for the absolute runtime prefix on the voter. Its executable must be Node 24 or
later, and its entry must be the extracted archive's `app.mjs`. Include the
other extracted runtime files under the same prefix. The voter checks the
compiled file inventory before importing the module.

```sh
CELLAR_NODE_INVENTORY=/absolute/node-inventory.json \
  cargo build --locked --config build.incremental=true -p cellar-javascript \
  --features node --example cellar-primitive-node-storage
```

Set `CELLAR_PRIMITIVE_COVERAGE` to the same unmanaged per-voter configuration
used by the [primitive lab](../primitive-coverage/README.md). Run the voter's
`provision` mode once with an absolute private directory, then start each voter
with its persistent data directory and public and internal listeners. All three
voters use the same compiled inventory and a fresh, isolated catalog.

The [primitive runner](../../tools/multi-raft/README.md) still needs to build and
mount that runtime closure from the staged archive, verify the running voter
and package, and drive the two-group Docker fault scenario. V8 and CPython
staging also remain pending. The development fixtures exercise application
operation-ID replay after a leadership transfer in one process.
