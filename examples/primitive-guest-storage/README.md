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
  --features embed --test primitive_guest_storage --run-ignored only \
  -E 'test(=v8_bundled_storage_survives_leader_transfer)'
```

The hosted materialized Quorum fixture also runs one packaged guest past the
native ingress deadline after a committed checkpoint. With the local RustFS
variables set, select `rustfs_node_packaged_storage_retires_expired_context`
with the `node` feature or `rustfs_v8_bundled_storage_retires_expired_context`
with the `embed` feature and the bundle above. Each checks bridge cleanup,
retirement of the original storage handle, and a fresh write in the same term.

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

With the local RustFS variables set, add `--ignored` and select
`rustfs_python_packaged_storage_retires_expired_context` for the hosted
ingress deadline, context retirement and same-term write checks.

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

### Packaged V8 voter

The [V8 voter example](v8_voter.rs) serves the same unmanaged `StorageProbe`
namespace using the embedded runtime. Build the bundle as described above and
pin its SHA-256 when building the voter.

```sh
bundle="$PWD/examples/primitive-guest-storage/app.bundle.js"
CELLAR_PRIMITIVE_V8_BUNDLE_SHA256="$(shasum -a 256 "$bundle" | cut -d ' ' -f 1)" \
  cargo build --locked --config build.incremental=true -p cellar-javascript \
  --features embed --example cellar-primitive-v8-storage
```

Use the same unmanaged configuration, `provision` command and voter startup
as the Node example. Point `CELLAR_PRIMITIVE_JAVASCRIPT_BUNDLE` at the bundle
on each voter, including when provisioning. The executable verifies the bytes
against its compiled-in digest before starting V8. The Docker diagnostic below
builds and stages this bundle from the committed sources.

### Packaged CPython voter

The [CPython voter example](python_voter.rs) embeds the same `app.py` as the
RF3 fixture and serves the same unmanaged namespace as the JavaScript voters.
It requires a build-bound [CPython runtime inventory](../../tools/python/README.md).
Use a provisioned CPython 3.14 with a shared libpython. The example has no
wheel dependencies or extra import roots. Build once so the capture tool can
inspect the executable's linked libraries, then rebuild with the inventory.

```sh
python=/absolute/runtime/bin/python3.14
state=$(mktemp -d)
example=examples/primitive-guest-storage
env -u CELLAR_PYTHON_INVENTORY PYO3_PYTHON="$python" \
  cargo build --locked --config build.incremental=true -p cellar-python \
  --features embed --example cellar-primitive-python-storage --target-dir "$state/build"
"$python" tools/python/environment.py capture --python "$python" \
  --native-host "$state/build/debug/examples/cellar-primitive-python-storage" \
  --source "$example/app.py" --filename app.py --descriptor "$example/python_descriptor.json" \
  --target "$(rustc -vV | sed -n 's/^host: //p')" --output "$state/python-inventory.json"
CELLAR_PYTHON_INVENTORY="$state/python-inventory.json" PYO3_PYTHON="$python" \
  cargo build --locked --config build.incremental=true -p cellar-python \
  --features embed --example cellar-primitive-python-storage --target-dir "$state/build"
```

Use the same unmanaged configuration, `provision` command and voter startup
as the Node example. Keep the verified runtime at the captured absolute
paths. The voter verifies its environment, embedded app and registrations
before starting CPython, and observes the joined native shutdown outcome.
The Docker diagnostic captures the runtime and binds that inventory into the
voter on the Linux lab.

### Docker diagnostic

Build the `primitive-node` image on the dedicated Colima lab from a clean
commit. The build embeds the Node inventory and leaves the application mount
empty. The runner verifies the staged tar against the image's source manifest,
then mounts those exact files read-only for provisioning and voting.

```sh
revision=$(git rev-parse HEAD)
git archive "$revision" | docker --context colima-cellar-multi-raft-p build \
  --target primitive-node --build-arg "SOURCE_REVISION=$revision" \
  -f tools/multi-raft/primitive.Dockerfile -t cellar-primitive-node-storage:run -
image=$(docker --context colima-cellar-multi-raft-p image inspect --format '{{.Id}}' \
  cellar-primitive-node-storage:run)
python3 tools/multi-raft/primitive_runner.py run --platform docker \
  --entry javascript-cell-storage --scenario retry \
  --only javascript-cell-storage-retry-umq1 --probe node-storage --image "$image" \
  --colima-profile cellar-multi-raft-p --colima-home /absolute/colima-home \
  --report /absolute/report --private /absolute/private
```

For V8, build the `primitive-v8` target and use `--probe v8-storage` with its
immutable image ID and a fresh report. The image builds the bundle from the
locked JavaScript tools and pins the resulting SHA-256 in its voter. The runner
checks the image revision, the bundle's build inputs and bytes, and the running
voter and mounted bundle digests. It keeps the bundle as a separate application
artifact and mounts those same bytes read-only for provisioning and voting.

```sh
revision=$(git rev-parse HEAD)
git archive "$revision" | docker --context colima-cellar-multi-raft-p build \
  --target primitive-v8 --build-arg "SOURCE_REVISION=$revision" \
  -f tools/multi-raft/primitive.Dockerfile -t cellar-primitive-v8-storage:run -
image=$(docker --context colima-cellar-multi-raft-p image inspect --format '{{.Id}}' \
  cellar-primitive-v8-storage:run)
python3 tools/multi-raft/primitive_runner.py run --platform docker \
  --entry javascript-cell-storage --scenario retry \
  --only javascript-cell-storage-retry-umq1 --probe v8-storage --image "$image" \
  --colima-profile cellar-multi-raft-p --colima-home /absolute/colima-home \
  --report /absolute/v8-report --private /absolute/v8-private
```

For CPython, use the `primitive-python` image. Its build captures the pinned
CPython 3.14.5 environment and rebuilds the voter with that inventory. The
runner checks the source, initializer and descriptor against the committed
inputs. The provisioner and each voter verify the same inventory digest before
starting the application.

```sh
revision=$(git rev-parse HEAD)
git archive "$revision" | docker --context colima-cellar-multi-raft-p build \
  --target primitive-python --build-arg "SOURCE_REVISION=$revision" \
  -f tools/multi-raft/primitive.Dockerfile -t cellar-primitive-python-storage:run -
image=$(docker --context colima-cellar-multi-raft-p image inspect --format '{{.Id}}' \
  cellar-primitive-python-storage:run)
python3 tools/multi-raft/primitive_runner.py run --platform docker \
  --entry python-cell-storage --scenario retry \
  --only python-cell-storage-retry-umq1 --probe python-storage --image "$image" \
  --colima-profile cellar-multi-raft-p --colima-home /absolute/colima-home \
  --report /absolute/python-report --private /absolute/python-private
```

Every probe routes `/cells/one` and `/peer-cells/one` to distinct shared classes
and groups on three constrained voters. The probes check SDK storage and
original operation-ID replay through each voter's public listener, then check
that the voters exit cleanly. The hosted tests additionally drop one successful
response, observe the commit before replay and check one cell under fresh
quorum membership in each group.

The hosted CPython test also compares `initial_storage`, `read_json_many` and
the `get_json` default through `/cells/one/storage`. The lost-reply write
persists a marker with `put_json` and the next write removes it with `delete`.
Readback on a different voter checks the marker before replay and verifies
that replay leaves it absent. The peer group's marker stays intact.

The Node, V8 and CPython packages have an independent owner-loss diagnostic.
Build the corresponding image above from the diagnostic's committed revision.
The probe parks a guest after `storage.sync()`, publishes a second write to
the same cell and verifies the original request is still pending when its
owning voter exits. The successor must serve both writes and the peer group's
unchanged value. The report includes the Docker journal and the two terms.

```sh
python3 tools/multi-raft/primitive_guest_lifecycle_probe.py --runtime V8 --image "$image" \
  --colima-profile cellar-multi-raft-p --colima-home /absolute/colima-home \
  --report /absolute/v8-lifecycle-report --private /absolute/v8-lifecycle-private
```

Use `--runtime Node` or `--runtime CPython` with its image and fresh report
paths for the other runtimes. Omitting `--runtime` selects CPython.
The default is unmanaged materialized Quorum with one cell per group.
Select `--namespace managed`, `--image-storage extents`, `--minimum s3`,
and `--occupancy 2` independently. Every voter must prove both group
histories and the selected occupancy before the kill. The survivors must
prove the same deployment, including the second cell in each group when
selected. The diagnostic verifies public readback. S3 archive-cut verification
and formal lifecycle ledger entries require their own evidence.

The packaged SQL diagnostic uses `Context.sql("DB").query` from a guest cell
and places the shared SQL database in a separate RF3 group. For V8, use its
immutable image with the existing Docker runner arguments and add
`--entry javascript-sql-binding --scenario retry --only javascript-sql-binding-retry-umq1 --probe v8-sql-binding`.
Use `--probe node-sql-binding` for Node. For CPython, use `python-sql-binding`
as the entry and `--probe python-sql-binding` with `--only python-sql-binding-retry-umq1`.
The test loses one successful response, reads the committed write through a
different voter, commits a later write and checks that replay returns the
original SQL result. A changed input under the same SQL key must refuse, and
both group histories must agree across all voters. Setup and state reads run
through the stateless SQL binding to leave the named guest's first child
identity for the original write. The authenticated fixture observes the same
Quorum child receipt before and after the later write and requires
`CommandConflict` for changed input under that identity. Formal acceptance
also requires recovery after losing the framework child's reply.

For an exact unmanaged JavaScript retry cell, replace
`--probe node-storage` with `--node-storage-retry` or replace
`--probe v8-storage` with `--v8-storage-retry`. Keep each runtime in a fresh
report and private directory. Both images include the native test driver
alongside the shell diagnostic. The driver loses one successful public
response, checks storage through another voter before replay, and records the
same-ID result and all four storage symbols under both observed group histories.
For the corresponding CPython cell, use `--python-storage-retry` in place of
`--probe python-storage`. The compiled driver records all nine classified
symbols and checks the independent marker before replay and after deletion.
The compiled driver accepts `umq1`, `umq2`, `ueq1`, and `ueq2` at Quorum and
`ums1`, `ums2`, `ues1`, and `ues2` at S3. The two-cell profiles write a distinct
value to a second cell in each group and read both values through different
voters before and after replay. The driver verifies the requested occupancy
in both roots through each voter's authenticated quorum observer.

Use `--only javascript-cell-storage-retry-ums1` for Node or V8 and
`--only python-cell-storage-retry-ums1` for CPython to select unmanaged,
materialized S3 with one cell per group. The compiled driver checks the
original and later archive cuts through distinct voters and binds both
observations to the exact SDK results in the report. Each S3 cut must match
the selected image form and occupancy. The configured profiles still need
independent Docker/RustFS evidence.

The managed profiles use `mmq1`, `mmq2`, `meq1`, and `meq2` at Quorum and
`mms1`, `mms2`, `mes1`, and `mes2` at S3. For example, use
`--only javascript-cell-storage-retry-mes2` for Node or V8 and
`--only python-cell-storage-retry-mes2` for CPython to select managed extent
images at S3 with two cells per group. The packaged voter declares its own two
storage classes. The compiled fleet CLI admits the three measured voters and
creates both first groups before public requests. The same lost-reply,
original-receipt and exact occupancy checks apply in every profile.

A guest voter at S3 has a private authenticated archive observer at
`POST /observe/archive/original` and `POST /observe/archive/later`. Call the
first after losing the original write reply and the second after the next
write, before sending another public request to that cell. The observer checks
the archive publication against the local voter's fresh quorum cut, restores
the complete held group and exact membership in separate storage, and checks
the named guest cell's keyed SQL rows. Managed voters open the archive through
their fleet-bound namespace. The reply includes the stage, cell, history, cut
and aggregate values. The observer refuses a mismatched cut or stage.
