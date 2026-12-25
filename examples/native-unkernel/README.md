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

## Benchmark Linux startup

The [benchmark](bench.rs) runs on Linux and macOS. Supply the number of cells
(1–8), the number of rounds, warm requests per cell per round and optionally
the kernel path. Run each cell count in a separate process.

```sh
cargo build --locked --profile lab -p cellar-container --features unkernel-wasmtime --example unkernel-bench
for cells in 1 2 4 8; do
  ./target/lab/examples/unkernel-bench "$cells" 20 10
done
```

Each round boots one fresh 96 MiB guest per named cell, checks that `uname -s`
returns `Linux`, then repeats that command in separate invocations. All cells
run concurrently in each batch. Every guest is destroyed before the next round.
The probe omits the example's SQL insert.

| JSON field | What it measures |
| --- | --- |
| `compile_us` | One-time image validation and Wasmtime compilation |
| `first_batch_from_main_us` | From Rust main through loading, compilation, host startup and the first batch of verified results |
| `boot_us` | Provider start through guest entrypoint launch with an already compiled image |
| `cold.request_us` | A fresh boot and first command including Cellar dispatch |
| `warm.request_us` | A command on a running guest including dispatch |
| `batch_us` | Time for all cells in one batch to respond |
| `rss_bytes` | Whole-process resident memory around each round, including shared runtime overhead |

Latencies use nearest-rank percentiles in microseconds. Throughput counts completed
commands over timed batches. Compare the first batch with subsequent requests to
decide where to compile the image. Resident memory samples can change with OS
pressure and allocator reuse. They do not measure peak memory or a guest RAM limit.
