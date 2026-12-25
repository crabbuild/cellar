<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Disposable Linux jobs in a Rust cell

Run Linux commands in Wasmtime and save the output in the cell's SQLite database.
The example embeds Cellar in one Rust executable. It needs neither Node.js nor Docker.

## Run it

From the repository root, fetch the pinned image once and build with the checkout's
Rust toolchain. Python is only needed for the download and the optional test.

```sh
python3 tools/qualification/unkernel/fetch.py
cargo build --locked -p cellar-container --features unkernel-wasmtime --example native-unkernel
./target/debug/examples/native-unkernel run
```

The first run in a new data directory prints one saved row.

```json
[
  {
    "exit_code": 0,
    "id": 1,
    "stderr": "processed 3 scores\n",
    "stdout": "Linux\ntotal=55\n"
  }
]
```

Each invocation starts and drains its own Cellar node. Run another job, then read
the last ten results, newest first. The second job starts with an empty guest
filesystem. The history command works even if you move the kernel file away.

```sh
./target/debug/examples/native-unkernel run
./target/debug/examples/native-unkernel history
```

The default data directory is `examples/.cellar/native-unkernel`. To choose paths,
use `run DATA_DIR KERNEL` and `history DATA_DIR`. Pass the same directory both times.
The default kernel is `tools/qualification/unkernel/unkernel.wasm`.

## How it works

[The embedded host](host.rs) sends one in-process request to the named cell
`JOBS/demo`. [The cell](main.rs) creates a guest, runs a fixed shell script with
`uname` and `wc`, adds three scores from a temporary file, then destroys the guest.

The cell decodes the output as UTF-8 and inserts stdout, stderr and the exit
code with a parameterized SQL statement. A nonzero command exit is also a result.

Each `run` is a new job. Command execution and the SQL insert are separate
operations. If the host crashes between them, the job may have run without a row.
See the [provider limits](../../crates/cellar-container/unkernel.md#lifetime-and-limits).

## Check persistence

The [smoke test](smoke.py) runs two jobs in a temporary directory and checks the
exact records after each restart with no host executables on the child's `PATH`.

```sh
python3 examples/native-unkernel/smoke.py target/debug/examples/native-unkernel \
  tools/qualification/unkernel/unkernel.wasm
```
