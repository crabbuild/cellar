<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# JavaScript guest storage on quorum

The same application loads as a Node ES module or an embedded V8 bundle. Its
public HTTP route addresses a `StorageProbe` cell by name. Each cell records a
checked storage update and a SQL row in one invocation. Repeating an operation
ID with the same increment returns its original result, and reusing it with a
different increment returns HTTP 409.

The [RF3 fixture](../../crates/cellar-javascript/tests/primitive_guest_storage.rs)
exercises two cells through a follower and checks their state after transferring
leadership. It uses native ingress, the materialized image form, quorum
durability, and a development object store. Run the Node fixture from the
repository root with Node on `PATH`.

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

Physical qualification still needs separate voter executables and guest artifact
staging in the [primitive runner](../../tools/multi-raft/README.md). The runner
must identify the executable and package from the same revision and exercise a
lost response to the original committed invocation with the Docker fault
journal. The two fixtures exercise application operation-ID replay after a
leadership transfer in one process.
