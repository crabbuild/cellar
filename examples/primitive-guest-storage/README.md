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

The [primitive runner](../../tools/multi-raft/README.md) still needs a language
voter that loads the staged Node package, V8 and CPython staging, and the Docker
fault driver that loses a response to the original committed invocation. These
development fixtures exercise application operation-ID replay after a leadership
transfer in one process.
