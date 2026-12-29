<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Measure the cell filesystem

Find out how a cell behaves with large files, after it moves to an empty node, and when
its object store fails.

[Filesystem design](../../docs/design/filesystem.md) · [API](../../crates/cellule/application/filesystem/README.md) · [Other performance tools](README.md)

| Question | Run | Needs |
| --- | --- | --- |
| How fast are writes, reads and recovery for one large file? | [Large files](#measure-large-files) | Nothing else |
| What happens to a write when its store fails before the proof? | [Store faults](#check-store-faults) | A disposable S3-compatible bucket |
| Do concurrent reads from Python and JavaScript return the right bytes? | [Guest reads](#check-concurrent-guest-reads) | Node.js or Python |

Each command is a test in this repository, so it also checks the data that it measures.

## Measure large files

```sh
mkdir -p .cellule
CELLULE_FS_CAPACITY_MIB=10 \
CELLULE_FS_CAPACITY_REPORT="$PWD/.cellule/filesystem-capacity.json" \
cargo test --locked -p cellule --test native_node \
  filesystem_dense_capacity_cold_recovery -- --ignored --nocapture
```

The run starts its own nodes and a private development bucket:

```text
 node A                        bucket                     node B, empty disk
 ───────────────────────       ───────────────────        ────────────────────────
 write the file in 1 MiB  ──►  cell history          ──►  read and check every block
 steps, each with a receipt                               append, then truncate
 edit it, read it back                                    wait for reclamation
 stop, delete local data
```

| Variable | Effect |
| --- | --- |
| `CELLULE_FS_CAPACITY_MIB` | File sizes to run: any of `10`, `100` and `1024`, separated by commas. All three by default. |
| `CELLULE_FS_CAPACITY_REPORT` | Path of the JSON report, rewritten after each size |
| `CELLULE_FS_CAPACITY_KEEP_FAILED` | `1` keeps the temporary directory of a failed run. The error names it. |
| `RUST_LOG` | Log filter, `warn` by default |

### Read the report

Each size also prints one line that starts with `DENSE_FILESYSTEM`. The report holds
the same objects in `profiles`:

| Field | Meaning |
| --- | --- |
| `writes`, `warm_reads`, `patches` | `count`, `p50_us`, `p95_us`, `p99_us` and `max_us` of each HTTP request |
| `recovery.first_admitted_read_ms` | From starting node B to its first answer |
| `recovery.cold_reads` | The same latency fields, on node B |
| `recovery.first_proven_write_us` | Time until node B's first write is proven durable |
| `node_file_bytes_peak_sampled`, `wal_bytes_peak_sampled`, `local_ltx_bytes_peak_sampled` | Largest sampled file lengths on node A |
| `bucket_object_bytes_current` | What the bucket holds at the end |
| `process_rss_before`, `process_rss_peak_sampled`, `process_rss_after` | Memory of the whole test process |
| `executable_sha256`, `debug_assertions` | Which build produced the numbers |

Before you compare two reports:

- Use the same machine, build profile and file size. The default test build shows that
  the code works, not how fast it is.
- Run one size per process when you compare memory.
- Read the latencies as whole requests. They include routing, hashing and the durability
  proof. A read returns a digest, not 1 MiB over HTTP.
- Treat sampled peaks as samples. A short spike can fall between two of them.

## Check store faults

These drills cut the object store off while a write waits for its proof. They check
that:

- The write is never acknowledged, and its owner stops serving.
- A node that cannot read the cell's history refuses the cell. It never serves an empty
  one in its place.
- A healthy node recovers the last acknowledged files and state.

Create a new, empty bucket for each run. Its name must start with
`cellule-filesystem-`, and the store must answer on a loopback address in region
`us-east-1`:

```sh
mkdir -p .cellule
export AWS_ACCESS_KEY_ID=test-access-key AWS_SECRET_ACCESS_KEY=test-secret-key
CELLULE_FS_S3_BUCKET=cellule-filesystem-drill-1 \
CELLULE_FS_S3_ENDPOINT=http://127.0.0.1:9000 \
CELLULE_FS_FAULT_REPORT="$PWD/.cellule/filesystem-fault.json" \
cargo test --locked -p cellule --test native_node \
  node_filesystem_faults::filesystem_s3_unproven_write_is_fenced_and_failed_recovery_refuses_admission \
  -- --ignored --exact --nocapture
```

| Test in `node_filesystem_faults` | How the store fails |
| --- | --- |
| `filesystem_s3_unproven_write_is_fenced_and_failed_recovery_refuses_admission` | Store calls fail |
| `filesystem_s3_socket_cuts_fence_unproven_writes_and_refuse_failed_recovery` | Connections close |
| `filesystem_s3_socket_stalls_fence_unproven_writes_and_refuse_failed_recovery` | Connections stay open and carry nothing |

The socket drills put a proxy in front of the lease store, the replica store and the
recovery reader. `socket_proxies` in the report counts the connections that each one
forwarded, denied or stalled, and must show `"joined": true`.

Never point a drill at a bucket that holds real data.

## Check concurrent guest reads

One handler can run several reads at once. The Python and JavaScript filesystem tests
check that each read returns its own bytes, that a shared position moves once for each
read, and that a restart changes nothing. Set a report directory to keep what they saw:

```sh
CELLULE_FS_CONCURRENCY_REPORT_DIR="$PWD/.cellule/filesystem-javascript" \
cargo test --locked -p cellule-javascript --no-default-features \
  --features embed,node --test filesystem -- --test-threads=1

CELLULE_FS_CONCURRENCY_REPORT_DIR="$PWD/.cellule/filesystem-python" \
cargo test --locked -p cellule-python --features embed --test filesystem
```

For Python, first choose the interpreter with `PYO3_PYTHON` and
`CELLULE_PYTHON_SITE_PACKAGES`, as the
[Python guide](../../crates/cellule-python/README.md) shows.

## What these runs do not cover

- The latency of a cloud object store
- Faults between nodes, full or slow disks, packet loss, and expired credentials
- Many small files, or many busy cells on one node
- Chunk sizes other than 64 KiB

Say so when you quote the numbers.
[Testing and qualification](../../docs/19-testing-qualification.md) describes what a
release needs.
