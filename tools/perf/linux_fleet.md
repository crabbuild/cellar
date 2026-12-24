<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Native SQLite fleet lab

Exercise ordinary Fleet with two witnesses per owner and ordered replication.
Use isolated test machines and disposable data. The controller kills a test
owner and stops all remaining processes at the end.

```text
dedicated load client  →  three Linux hosts on separate disks  →  private RustFS
       SSH + HTTP             direct peer connections            separate host
```

## Local check

Install RustFS and Python 3.11 or newer. Build the native fixture from the
repository root. Give each run a new directory on the test volume.

```sh
cargo build --locked -p cellar-main --bin cellar-perf-cells
python3 tools/perf/linux_fleet.py "$HOME/Workspace/fleet-smoke" \
  --local target/debug/cellar-perf-cells --ttl-ms 5000 --requests 48
```

Local mode runs three processes and a proxied RustFS together. Use it to
check the workload, proof accounting and recovery. It cannot qualify performance.

## Linux setup

Use three dedicated Linux machines of the same hardware and kernel, each with
a separate local SSD, Python 3.11+, SQLite 3.35+, findmnt and a verified SSH
host key. Put `~/cellar-lab` on ext4, XFS or Btrfs.

Build once on Linux using
the pinned toolchain and `cargo build --locked --release -p cellar-main --bin
cellar-perf-cells`. Copy the resulting executable to
`~/cellar-lab/cellar-perf-cells` on all three hosts. Record its SHA-256 digest.
Keep ports 8787 and 8788 private and free for the benchmark.

Use a separate, trusted, isolated network with a dedicated HTTP RustFS endpoint
in us-east-1. Give the controller temporary test-only `AWS_ACCESS_KEY_ID` and
`AWS_SECRET_ACCESS_KEY` with bucket creation and object access. The controller
passes these to agents over SSH stdin. Never use production credentials. Set
NO_PROXY for all test addresses. Save an inventory outside the repository.

```json
{
  "hosts": {"bench-a": "10.10.0.11", "bench-b": "10.10.0.12", "bench-c": "10.10.0.13"},
  "endpoint": "http://10.10.0.20:9000",
  "sha256": "replace with the 64-character Linux binary digest"
}
```

```sh
python3 tools/perf/linux_fleet.py /bench/run-001 --linux /bench/hosts.json \
  --ttl-ms 5000 --clients 16 --requests 1600
```

The [controller](linux_hosts.py) checks machine and boot identities, kernel,
filesystem type, architecture, CPU count and binary digest. It creates a fresh
bucket and a new directory of the same name under each host's lab root. Keep
the run directory for audit. Retire the test buckets and node directories
under the lab's retention policy. Confirm physical disk isolation and host
idleness separately.

## Reading the results

The [driver](linux_fleet.py) uses primed HTTP connections, one request at a
time per client and no write retries. Each write increments a SQLite counter
and returns its value. Single-client, hot owner, hot forwarded, independent
owner and independent forwarded cases include the drain to the last response.
Independent cases round concurrency down to a multiple of three.

Each response
must agree with cell ownership, per-client order, a gapless counter and final
readback. The last case ends with a process kill, a read through a survivor
and a verified write. Recovery includes probe delays and the remaining lease.

## Comparison limits

Use before/after gate releases for proof attribution. Queue and RTT counters
measure replication jobs. Ticket samples measure readiness, including ties.
Neither is a count of user writes. Keep mixed bucket results separate.

The external SQLite FULL WAL check times 100 commits after ten warmups on each
storage volume. Stable runs require p50 at most 0.65 ms and p99 at most 3 ms
on both sides of each case. Probes can miss stalls during load.

Compare repeated, alternating release builds with the same lease TTL, hardware,
workload, store, ingress and proof requirements. Retain failures and check
client saturation independently. This closed-loop fixture measures Cellar
only. It does not establish a Cello comparison, offered-load capacity or
survival of a disk or power failure.
