<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Follower transport and storage experiments

Purpose: Compare ordered replication streams and preallocated follower storage while keeping the acknowledgement and recovery requirements explicit.

[Design library](README.md) · [Fleet drill method](../19-testing-qualification.md#fleet-drill-method)

These are local development measurements on a shared arm64 macOS host with
external storage. The source base was `02140b9fa` plus the P1 changes. Load
from other builds varied. Treat timing differences as hypotheses for an
isolated multi-node run. No production transport default or log format changes
as a result of these experiments.

## Ordered replication

The [signed loopback benchmark](../../crates/cellar/tests/support/log_transport_benchmark.rs)
uses the [follower implementation](../../crates/cellar/durability/log/mod.rs)
over HTTP/1.1 and an upgraded stream. Each sample uses a fresh directory and
follower session. One warm-up window establishes the connection. The timed
part submits 128 entries of 4 KiB each. Each acknowledgement must confirm the
correct epoch and sequence. A fresh store then reads the complete tail and
checks every sequence and payload.

Compare HTTP to a one-frame stream to isolate the transport difference.
An eight-frame window also changes how many appends can share one durable
batch. It measures the combined benefit. The test rotates the order across
three rounds. It does not simulate partitions, stream reconnection, lease
loss or replication across failure domains.

```sh
TMPDIR="$HOME/Workspace/Github" cargo nextest run --locked --build-jobs 2 \
  -p cellar-main --test native_log_protocol --run-ignored only \
  -E 'test(signed_follower_transport_comparison)' \
  --test-threads=1 --success-output immediate
```

The benchmark's Git blob was `74be49fca519a82404de570899525ebef8028969`.
All nine samples passed the acknowledgement and reopen checks. The table
reports each run's elapsed time and the median throughput. The file count
includes the warm-up window, while the timed entry count excludes it.

| Transport | Window | Elapsed seconds for 128 entries | Entries/s | Batch files |
| --- | ---: | --- | ---: | ---: |
| Signed HTTP | 1 | 6.829, 9.862, 7.211 | 17.8 | 129 |
| Ordered stream | 1 | 7.461, 8.196, 8.538 | 15.6 | 129 |
| Ordered stream | 8 | 1.765, 1.663, 1.487 | 77.0 | 33–34 |

The one-frame stream showed no throughput advantage. At eight frames, the
follower grouped writes into fewer batches and achieved 4.34 times the
median throughput of serial HTTP. The median of the three per-run median
window latencies rose from 50.2 ms for HTTP to 99.6 ms for eight frames.
These measurements include follower I/O and the caller's windowing policy.
They cannot isolate network overhead or establish a gain over pipelined
HTTP. Keep the default and qualify a bounded stream window under sustained
load, slow followers and reconnects before considering a rollout.

## Preallocated follower WAL

The [storage probe](../../tools/perf/follower_wal.py) models the file barriers
in `FollowerStore::append_batch` and `persist_timed`. Both modes sync each data
write, sync a separate end watermark, rename it and sync its directory.
The batch mode also syncs the directory for each newly created batch. The
WAL mode creates and fills one segment, syncs it and the directory once,
then overwrites fixed slots. The timed interval includes initialization.
The probe checks all records on reopen and checks that a zeroed slot below
the published end is rejected. It uses synthetic records and a private
scratch directory, with no access to fleet state.

```sh
python3 tools/perf/follower_wal.py "$HOME/Workspace/Github" --rounds 4
python3 tools/perf/follower_wal.py "$HOME/Workspace/Github" --rounds 8
```

The probe's Git blob was `e54338fedccc6791653a25f8f1fbf652cec96b8e`.
Each pair used 128 records per mode. Order alternated within each campaign.
Times below are medians of the 12 complete runs per mode, including setup.

| Record size | Batch files | Preallocated WAL | Pairs where WAL finished first |
| --- | ---: | ---: | ---: |
| 4 KiB | 477.9 ms | 515.2 ms | 5 of 12 |
| 64 KiB | 568.0 ms | 579.3 ms | 4 of 12 |

Preallocation reduced directory syncs from 256 to 129 and increased file
syncs from 256 to 257. It did not consistently improve elapsed time. Keep
the existing batch files. Before considering a production WAL, test the
actual storage classes and implement crash cuts for torn writes, durable
end publication, rotation, truncation, segment reuse and epoch sealing.
An allocated file length cannot prove a sequence was committed.
