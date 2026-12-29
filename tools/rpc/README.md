<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Typed RPC conformance tools

Check that typed RPC behaves the same in Rust, Python, V8 and Node.js, and stays
correct when peers, guest runtimes or owners fail.

[Design](../../docs/design/typed-rpc.md) · [Code generator](../cellule-rpc-codegen/README.md) · [Sample contract](fixtures/counter.proto) · [CI workflow](../../.github/workflows/typed-rpc.yml)

```mermaid
flowchart LR
    P["counter.proto"] --> R["Rust"]
    P --> Y["Python"]
    P --> V["V8"]
    P --> N["Node.js"]
    R --> S["Suite runs every caller and provider pair"]
    Y --> S
    V --> S
    N --> S
    S --> J["JSON report"]
    J --> A["Auditor script"]
```

## Run a suite

Install the guest toolchains once, from the repository root:

```sh
npm ci --prefix tools/javascript --ignore-scripts
npm ci --prefix tools/rpc --ignore-scripts
python3.14 -m venv .cellule/rpc/python
.cellule/rpc/python/bin/python -m pip install protobuf==7.34.2
```

Then build the JavaScript fixtures and run the default suite:

```sh
export PYO3_PYTHON="$PWD/.cellule/rpc/python/bin/python"
export CELLULE_RPC_PYTHON_SITE="$("$PYO3_PYTHON" -c 'import site; print(site.getsitepackages()[0])')"
npm run build --prefix tools/rpc
cargo run --locked -p cellule-rpc-qualification --features full -- \
  --suite local --report .cellule/rpc/local.json
```

| You need | For |
| --- | --- |
| Node.js 24 | The V8 and Node.js fixtures |
| CPython 3.14, or the free-threaded `python3.14t` | The Python fixture. Cargo builds against the one that `PYO3_PYTHON` names. |
| `protoc` 34.x | Regenerating fixtures only |
| A Unix host | The crash, worker, V8 and Python lifecycle suites |

| Option | Effect |
| --- | --- |
| `--suite NAME` | Selects a suite from the tables below. The default is `local`. |
| `--report PATH` | Writes the report to a file as well as standard output. |
| `--python-mode gil` or `free-threaded` | Fails unless the loaded interpreter runs in this mode. |

The runner has no `--help`. An unknown argument prints the accepted ones.

## Generate

| Task | Command |
| --- | --- |
| Generate code from a contract | See [Change a contract](#change-a-contract) |
| Bundle the V8 and Node.js fixtures | `npm run build --prefix tools/rpc` |
| Write message vectors | `node tools/rpc/profile/vectors.mjs --write` |
| Find stale message vectors | `node tools/rpc/profile/vectors.mjs --check` |

## Conformance

Start with the checks that need no node:

| It checks | Command |
| --- | --- |
| JavaScript codecs and clients | `npm test --prefix tools/rpc` |
| Generated TypeScript APIs | `npm run typecheck --prefix tools/rpc` |
| Python codecs and clients | `.cellule/rpc/python/bin/python -B tools/rpc/test_python_rpc.py` |
| Python cancellation | `python3 tools/rpc/test_python_cancellation.py` |
| Python failure codes | `python3 tools/rpc/test_python_failure.py` |
| Generated Python types | `.cellule/rpc/python/bin/python -m mypy --config-file tools/rpc/mypy.ini`, after installing `tools/rpc/requirements.lock` |

Then test each runtime against real cells:

```sh
cargo test --locked -p cellule --test native_typed_rpc --test typed_rpc_profile
cargo test --locked -p cellule-javascript --features embed,node --test typed_rpc
cargo test --locked -p cellule-python --features embed --test typed_rpc
cargo test --locked -p cellule-rpc-qualification --features full --test mixed_facets
```

The last command checks facets whose parent and child use different languages. Run the
suites below with `--suite NAME`:

| Suite | It checks |
| --- | --- |
| `local` | Every caller and provider pair on one node, then again after a restart |
| `remote` | Every pair between two authenticated nodes, concurrent callers and a handoff |
| `profile` | The other Protobuf types through every pair. It runs alone, outside `all`. |
| `provider-limits` | A provider whose limits are stricter than its callers' |
| `guest-control` | Refusal of malformed or oversized call metadata from a guest |
| `deadline` | One budget across nodes, nested calls and codecs |
| `cancellation` | Abort signals and dropped calls |
| `cycles` | A cell that calls itself, directly or through another cell |

## Crash and recovery

| Suite | It checks |
| --- | --- |
| `crash` | An owner killed before the handler, inside a transaction or after a sync |
| `recovery` | Refusal of a cell whose storage root is missing or replaced |
| `proof` | Replies while a durability proof is withheld or fails, and an owner that loses its lease |
| `fence` | Only the lost-lease part of `proof` |
| `proof-wait` | Cancellation and deadlines while a reply waits for its proof |
| `provenance` | Failures after a parent cell commits. They must report `unknown`. |
| `peer-faults` | A peer connection that drops, cuts a request short, loses a reply, or carries an altered or oversized message |
| `worker-failure`, `worker-shutdown` | A Node.js worker killed during a call, or its node stopped |
| `v8-termination`, `v8-shutdown` | A V8 isolate ended by its watchdog during a call, or its node stopped |
| `lifecycle` | The worker and V8 suites above, in one run |
| `python-cancellation` | Python handlers that suppress cancellation |
| `python-supervision` | A Python handler that never ends. Shutdown must report it, and process exit must end it. |
| `all` | Every suite except `profile`. Plan for a long run. |

Names that end in `-smoke` or `-repro`, `proof-recruitment` and `recovery-probe` run a
few cases for diagnosis. They never count as coverage.

## Performance and capacity

These tools check limits and memory ownership. None of them measures latency or
throughput.

| It checks | Command |
| --- | --- |
| Request and response quotas at the caller and the owner | The `saturation` suite |
| Allocation while decoding a message | `cargo test --locked -p cellule --test native_rpc_decode_allocation` |
| Allocation while handling a reply | `cargo test --locked -p cellule --test native_rpc_reply_allocation` |

## Read a result

1. Check the exit status first. A run can fail after it writes a report, for example
   when its diagnostics were lost.
2. Open the report. The runner deletes the old file at the start, and writes a new one
   only after every node drained and every runtime stopped.
3. Run the auditor for that suite. It looks for missing cases, then corrupts copies of
   the report to prove that it rejects them.

```sh
cargo run --locked -p cellule-rpc-qualification --features full -- \
  --suite saturation --report .cellule/rpc/saturation.json
python3 tools/rpc/check_saturation.py .cellule/rpc/saturation.json
python3 tools/rpc/check_python_mode.py --expected gil .cellule/rpc/saturation.json
```

| Report | Auditor in `tools/rpc/` |
| --- | --- |
| `profile` | `check_profile.py` |
| `provider-limits`, `all` | `check_provider_limits.py` |
| `provenance`, `all` | `check_provenance.py` |
| `guest-control` | `check_guest_control.py` |
| `peer-faults` | `check_peer_faults.py` |
| `saturation` | `check_saturation.py` |
| Any | `check_python_mode.py` |

| Field | Expected value |
| --- | --- |
| `cases` or `pairs` | One entry for each case, or each caller and provider pair, that ran |
| `language_runtimes_joined` | `true` |
| `bridge_reservations_after_join` | `0` |
| `python_runtime` | The interpreter and mode that ran, at startup and after the cases |

A report describes one run on one machine. It never qualifies a release, so fields
such as `release_qualified` and `remote_fleet_qualified` are always `false`.

### Diagnose a lost lease

The suites use short node leases. If a case fails because an owner lost its lease, log
each stage of the lease write:

```sh
RUST_LOG='warn,cellule::actor::effects=info,store[node_lease_store]=debug' \
  cargo run --locked -p cellule-rpc-qualification --features full -- --suite local
```

Compare the `elapsed_us` values of the `local_store_put_phase` events that share an
`operation`. The largest gap names the slow stage.

## Add a fixture

Three files implement the Counter: `native_counter.rs`, `python.py` and `app.ts`, which
V8 and Node.js share. Give all three the same behavior.

### Change a contract

Edit the `.proto` file, then regenerate its descriptor and code:

```sh
protoc -I tools/rpc/fixtures --include_imports \
  --descriptor_set_out=tools/rpc/fixtures/counter.binpb counter.proto
cargo run --locked -p cellule-rpc-codegen -- \
  --descriptor tools/rpc/fixtures/counter.binpb --out tools/rpc/fixtures/generated \
  --languages rust,python,typescript,javascript
```

| Contract in `fixtures/` | Output folder | Languages |
| --- | --- | --- |
| `counter.proto` | `generated` | All |
| `profile.proto` | `profile-generated` | All |
| `native-layout.proto` | `native-layout-generated` | `rust` |

### Add a message vector

1. Add a case to [`profile/cases.json`](profile/cases.json), then run
   `node tools/rpc/profile/vectors.mjs --write`.
2. Update the expected counts in `check_profile.py`, `profile/check_vectors.py` and
   `host/profile/mod.rs`.
3. Check the vectors against each Protobuf library:

```sh
node --test tools/rpc/profile-vectors.test.mjs
.cellule/rpc/python/bin/python tools/rpc/profile/check_vectors.py
.cellule/rpc/python/bin/python tools/rpc/test_profile_vectors.py
```

### Add a suite

1. Put the suite in its own module under `host/`.
2. Add its name in [`host/main.rs`](host/main.rs), and add it to `selected` and `all` in
   [`host/dispatch.rs`](host/dispatch.rs).
3. Give its report an auditor that rejects a missing or altered case.
4. Run `cargo test --locked -p cellule-rpc-qualification --features full -- --test-threads=1`.

Never lengthen a lease or a deadline, or add a retry, to make a case pass.

## Files

| Path | Role |
| --- | --- |
| `fixtures/` | Contracts, descriptors, generated code and message vectors |
| `native_counter.rs`, `python.py`, `app.ts` | The Counter in three languages |
| `v8.ts`, `node.mjs` | V8 and Node.js entry points |
| `host/` | The suite runner, `cellule-rpc-qualification` |
| `profile/` | Vector cases, and providers for the `profile` suite |
| `protoc-gen-cellule.mjs` | The TypeScript and JavaScript plugin that the code generator runs |

The [Typed RPC workflow](../../.github/workflows/typed-rpc.yml) starts by hand. It runs
the focused suites and `all` on both Python modes.
