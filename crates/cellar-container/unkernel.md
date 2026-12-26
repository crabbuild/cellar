<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Disposable Linux guests with unkernel

The Cellar Native Linux Runtime gives a root cell a temporary Linux shell and
filesystem using upstream unkernel and Wasmtime. No Docker socket is needed.

Status: **Experimental** · [Provider](unkernel/mod.rs) · [Rust test](tests/unkernel.rs) · [Durable Object test](../cellar-javascript/tests/unkernel.rs)

```mermaid
flowchart LR
    C["Cell and durable storage"] --> S["Invocation session"]
    S --> P["Rust provider"]
    P --> R["Wasmtime in the Rust host"]
    P --> N["Supervised Node process"]
    R --> W["Linux in WebAssembly and BusyBox"]
    N --> W
```

Try the [runnable Rust example](../../examples/native-unkernel/README.md) to
execute Linux commands and retrieve their results from SQLite after a restart.

## Configure the host

For an embedded Rust host, enable `cellar-container/unkernel-wasmtime` (Rust 1.98+).
Fetch the [pinned kernel](../../tools/qualification/unkernel/fetch.py) once at
packaging time. Supply its bytes from a file or `include_bytes!`. Cellar verifies
the digest and compiles the image synchronously. Share it before serving requests.
Native execution requires no Node.js, JavaScript SDK or Docker installation.

For faster restarts, use `Image::compile_cached(&bytes, directory)` with an
absolute, private directory. Treat cached native code like the host executable.
Keep the directory out of guest and tenant control. The host still verifies
the kernel on every load. Only compiled code is reused across guests.

This example uses `anyhow` and reads `unkernel.wasm` from the working directory.
Keep the provider in your application and pass the cell context to each job.

```rust,no_run
use cellar::sdk::{containers::ExecOutput, Context};
use cellar_container::{
    unkernel::{Config, Image, Job, Unkernel},
    Ownership,
};
use std::sync::Arc;

fn provider() -> anyhow::Result<Unkernel> {
    let bytes = std::fs::read("unkernel.wasm")?;
    let image = Arc::new(Image::compile(&bytes)?);
    let config = Config::wasmtime("JobLog", image, Ownership::LocalChecksAndExpiry)?;
    Ok(Unkernel::new(config))
}

async fn count_lines(
    compute: &Unkernel,
    context: &Context,
    data: Vec<u8>,
) -> anyhow::Result<ExecOutput> {
    let job = Job::new(["wc", "-l", "/tmp/input"])
        .file("/tmp/input", data)
        .max_output_bytes(4096);
    compute.run(context, job).await
}
```

[Each job](unkernel/job.rs) gets a private guest within the provider's capacity.
A job leaves existing shells alone. Supply up to 32 distinct absolute file paths
under existing directories and at most 1 MiB of input in total. Files use mode
`0600`. Only use trusted commands. Pass request data through files.

The result holds byte vectors `stdout` and `stderr` and an integer `exit_code`,
including nonzero exits. The combined output limit defaults to 64 KiB and can
reach 1 MiB. Overflow fails the job. The provider waits for teardown on success
and failure. Dropping the future requests cancellation and the supervisor reaps
the guest before releasing capacity. No job is retried.

## Runtime options

Each [Wasmtime guest](unkernel/wasm/kernel.rs) runs on a blocking task in the
execution domain. Linux tasks share RAM only within one guest. The host implements
the pinned kernel's task switches and routes commands and ports over virtio-vsock.

For the separate Node backend, enable `cellar-container/unkernel` and use
`Config::new(class, node, package, ownership)`. Supply absolute paths to Node.js
24.20+ and the [installed package](../../tools/qualification/unkernel/package.json).
Both features are opt-in. The selected backend never falls back to the other.

For a reusable shell, open an [adapter session](README.md#choose-a-provider) per event. For
JavaScript or Python, pass the provider to `Source::container_provider`. Declare the
class in the Workers facade's `containers` list for [Durable Objects](../cellar-javascript/tests/support/unkernel.mjs).
No Dockerfile or engine configuration is needed.

## Durable receipts

Use [run_once](unkernel/durable.rs) with a stable key of 1–256 bytes per cell.
Cellar reserves the key in the cell's `unkernel_jobs` table and syncs before
booting. This also commits earlier writes. Call outside a transaction.

A repeated key returns the stored state. Changed arguments, files, output budget, backend,
root image, volume name, network alias or egress grants fail the comparison. Use versioned keys for changes
in application semantics. Preserve the table for as long as retries are possible.

`Job::cancel_on` accepts an AbortSignal. Cancellation can stop further work
but cannot undo network effects. On restart, `Unkernel::job_state` reads the receipt
without a kernel. A lost acknowledgement can leave an unresolved reservation.
Check that the old worker has stopped and verify the outcome independently
before calling `reconcile_job`. A reservation never authorizes another execution.

## Persistent data in native jobs

Use [Job::volume](unkernel/job.rs) to attach one cell-owned ext4 disk at
`/data`. A new name starts from the kernel's empty template. Jobs without this
option keep their original disposable filesystem.

```rust,no_run
use cellar::sdk::Context;
use cellar_container::unkernel::{Job, JobState, Unkernel};

async fn append(compute: &Unkernel, context: &Context) -> anyhow::Result<JobState> {
    let job = Job::new(["sh", "-ec", "echo run >> /data/runs; wc -l < /data/runs"])
        .volume("workspace");
    compute.run_once(context, "batch-42", job).await
}
```

On exit zero, Cellar syncs the guest, stops it and publishes the changed blocks
in `unkernel_volumes`. A concurrent write or restore rejects a stale writer.
A nonzero exit or interrupted command discards its private disk.

Each disk allows 8 MiB of changed blocks including ext4 metadata, even if Linux
reports more free space. Cellar stores the checksummed image in binary chunks
of at most 1 MiB in one transaction. Each snapshot stores another copy.
Budget SQLite space for page indexes, checksums and transaction overhead.

With `run_once`, the volume update and completion receipt share a transaction.
A missing acknowledgement can still mean both committed. Check the receipt
before taking further action. Reconciliation cannot supply a missing successful
disk update. Remote effects such as POSTs remain separate.

### Disk snapshots

Use `Unkernel::snapshot_volume(context, "workspace", "v1").await?` to save the
last committed [disk](unkernel/volume.rs). Use `restore_volume` or `delete_snapshot` with the same
arguments. Names are 1–128 bytes without NUL. Restoring leaves receipts, RAM,
processes and other SQLite data alone. Use a new key to run a new job after
restore. Call these operations outside a transaction. Their storage sync
also commits earlier writes.

## Prepared Linux templates

Prepare trusted dependencies once per active cell. Each restored job starts
with the same files and its own writable overlay. Only the immutable state is
shared. The [PDF batch example](../../examples/native-unkernel/README.md#extract-text-from-a-pdf)
keeps the template in the cell and stages each document after restore.

```rust,no_run
use cellar::sdk::Context;
use cellar_container::unkernel::{Job, Unkernel};

async fn run_batch(compute: &Unkernel, context: &Context) -> anyhow::Result<()> {
    let setup = Job::new(["sh", "-ec", "echo ready > /tmp/state"]);
    let template = compute.prepare(context, setup).await?;
    for _ in 0..2 {
        let job = Job::new(["sh", "-ec", "cat /tmp/state && rm /tmp/state"]);
        let output = compute.run_prepared(context, &template, job).await?;
        anyhow::ensure!(output.exit_code == 0 && output.stdout == b"ready\n");
    }
    template.invalidate();
    Ok(())
}
```

Keep templates within one provider, execution domain, cell and ownership epoch.
Setup must exit zero. Each job takes a guest slot until teardown. Saved RAM
is separate from that limit. Budget it with `Template::retained_bytes`.
Invalidating any handle prevents new runs. Existing runs can finish.

Each clone gets a new hostname and fresh host input to the Linux random pool.
Processes, files and application RNG state can be duplicated. Keep secrets,
sessions and stateful services out of setup. Volumes, Ethernet and egress
grants are unavailable. Use a one-use checkpoint for a live session.

## Virtual CPUs

`Image::compile` uses one CPU. Use `Image::compile_with_cpus(&bytes, 2)?`
or `Image::compile_cached_with_cpus(&bytes, &directory, 2)?` to select
1–16 CPUs. Cellar derives and verifies the bundled SMP kernel in Rust,
shares RAM within one VM and runs a scheduler per CPU. Boot and resume
check the online CPU set.

Budget one blocking worker per CPU plus capacity for host work. The
512-task limit applies across the VM. Guest RAM defaults to 96 MiB through
eight CPUs and 256 MiB above eight. Reducing RAM can prevent Linux from
allocating per-CPU storage at boot.

## Durable Linux workspaces

Configure the same secret random `Config::checkpoint_key`, pinned kernel,
root image, CPU count and guest memory size on every eligible host. Keep one
[workspace handle](unkernel/workspace/mod.rs) on the owning cell. Pass
the current event context on each call. Use `create_workspace` once and
`workspace` to recover after activation or ownership transfer.

```rust,no_run
use cellar::sdk::Context;
use cellar_container::unkernel::{Job, Unkernel};

async fn branch(compute: &Unkernel, context: &Context) -> anyhow::Result<()> {
    let mut main = compute.create_workspace(context, "main").await?;
    let setup = Job::new(["sh", "-ec", "echo ready > /tmp/state"]);
    anyhow::ensure!(main.run(context, setup).await?.exit_code == 0);
    main.save_template(context, "ready").await?;
    let mut trial = main.fork(context, "trial").await?;
    let edit = Job::new(["sh", "-ec", "echo changed > /tmp/state"]);
    anyhow::ensure!(trial.run(context, edit).await?.exit_code == 0);
    main.hibernate(context).await?;
    let mut recovered = compute.workspace(context, "main").await?;
    let read = Job::new(["cat", "/tmp/state"]);
    anyhow::ensure!(recovered.run(context, read.clone()).await?.stdout == b"ready\n");
    let template = compute.load_template(context, "ready").await?;
    anyhow::ensure!(compute.run_prepared(context, &template, read).await?.exit_code == 0);
    trial.delete(context).await?;
    compute.delete_template(context, "ready").await?;
    Ok(())
}
```

A zero exit publishes a compressed, encrypted VM checkpoint and advances the
generation in a single SQLite transaction. Cellar waits for storage sync.
A nonzero exit discards the guest. A lost acknowledgement can follow a commit.
Reopen and inspect the generation before considering a retry. Call outside
storage transactions. Sync also covers earlier writes.

Each open replaces the previous claim. Publication checks the cell, epoch,
claim and generation. The fleet must fence writes to the authoritative cell
database. A disconnected VM may still compute locally until stopped. External
network grants, Ethernet and writable volumes are excluded. Keep background
processes quiescent between commands. Recovery restores the last committed
command boundary. Uncommitted background activity can disappear.

### Hibernation and retention

Idle guests retire after 30 seconds by default, on slot pressure or at the
guest lifetime limit. Set `Config::workspace_idle_timeout` to zero for
immediate retirement.

Forks and durable templates share the committed artifact.
A new successful command writes a full replacement. Budget SQLite and replica
capacity for each retained generation. Deleting the last reference releases
its chunks. Loaded templates remain valid until invalidated or dropped.
Cloning duplicates process state and secrets. Use trusted workloads.

## Live VM checkpoints

The native backend can preserve guest RAM, running Linux processes and the
disposable root overlay between jobs. Linux parks its tasks at a consistent
point. Cellar retires the original guest before returning the checkpoint.

```rust,no_run
use cellar::sdk::{containers::ExecOutput, Context};
use cellar_container::unkernel::{Job, Unkernel};

async fn resume_work(compute: &Unkernel, context: &Context) -> anyhow::Result<ExecOutput> {
    let setup = Job::new(["sh", "-ec", "echo prepared > /tmp/session"]);
    let (result, snapshot) = compute.checkpoint(context, setup).await?;
    anyhow::ensure!(result.exit_code == 0);
    compute.resume(context, snapshot, Job::new(["cat", "/tmp/session"])).await
}
```

Cellar restores only live pages into private RAM. Resume consumes the
snapshot and requires the same provider, execution domain, cell and ownership
epoch. Both checkpoint modes disallow writable volumes, Ethernet and egress
grants. Host connections and terminal handles do not survive.

To [resume across processes](unkernel/portable.rs), configure both hosts with
`Config::checkpoint_key` using the same secret random 32-byte key. Save the
encrypted bytes from `checkpoint_portable` separately from SQLite. Pass those
bytes to `resume_portable` on the same logical cell with matching kernel,
root image and RAM size. See the [example](../../examples/native-unkernel/README.md#resume-a-linux-process).

The cell keeps one ticket per export in `unkernel_checkpoints`. Preserve that
table with the cell and keep a single authoritative copy. Rolling back or
cloning the database can re-enable spent tickets. Call outside transactions.
Each operation syncs earlier writes. Resume spends the ticket before boot.
A later failure or lost acknowledgement can leave the checkpoint unusable.

## Native images and HTTP

Attach the verified Alpine or Debian [root disk](unkernel/wasm/block.rs) with
`Image::with_distro` before sharing the kernel. The read-only EROFS bytes live
in host memory once per image. Writes use a disposable guest overlay.

For a prepared unkernel root, use `Image::with_rootfs(bytes, sha256)` with a
trusted lowercase digest pinned separately. The host checks the digest,
EROFS or ext4 magic and `kwroot` label. Supply compatible userspace and init.

Use `cellar image build` with a trusted Dockerfile or local Linux ARM64 image.
`cellar image inspect` checks the bundle offline. The [PDF example](../../examples/native-unkernel/README.md#extract-text-from-a-pdf)
loads it with `cellar::native_deploy::read_unkernel_root` and `Image::with_rootfs`.

`Job::oci` calls the packaged launcher. For a non-root `USER`, the launcher
changes ownership of staged files, clears supplementary groups and switches
identity before running the command. Bootstrap and direct `Job::new` commands
still run as guest root. Jobs require no registry connection or Docker daemon.

The host can grant fixed GET and POST endpoints to selected Wasmtime jobs.

```rust,no_run
use cellar::sdk::{containers::ExecOutput, Context};
use cellar_container::unkernel::{Config, Job, Unkernel};

async fn report(context: &Context, config: Config) -> anyhow::Result<ExecOutput> {
    let config = config
        .allow_get("report", "https://example.org/report")?
        .allow_post("archive", "https://example.org/archive")?;
    let compute = Unkernel::new(config);
    let job = Job::new(["sh", "-ec",
        "/tmp/.cellar-http/get report > /tmp/data; /tmp/.cellar-http/post archive < /tmp/data"])
        .allow_get("report")
        .allow_post("archive");
    compute.run(context, job).await
}
```

Only grant trusted, operator-configured URLs. The [helper](unkernel/wasm/egress.rs)
uses Cellar's host HTTP client and its DNS, TLS and destination policy. Use
a restricted client without ambient credentials.

The guest supplies an alias and,
for POST, up to 64 KiB from stdin as `application/octet-stream`. Each POST
alias permits one upload per job. Use application idempotency keys for remote
mutations. Sending a request and committing the cell are separate operations.

Requests run sequentially, at most eight per job, with up to 256 KiB per response
and 1 MiB total. The helper emits the binary body. Redirects, non-2xx status
and unknown routes fail the job. Keep `/tmp/.cellar-http` free for the helper.

### Outbound TCP

Allow one binary request per alias to a fixed IP and port. Use a trusted
service that reads until EOF and closes its response. This is raw TCP.
Use HTTPS grants when you need TLS. The host opens the connection and
enforces a five-second timeout. The guest gets no DNS or IP route.

```rust,no_run
use cellar_container::unkernel::{Config, Job};

fn lookup(config: Config, data: Vec<u8>) -> anyhow::Result<(Config, Job)> {
    let config = config.allow_tcp("lookup", "192.0.2.10:9000".parse()?)?;
    let job = Job::new(["sh", "-ec", "/tmp/.cellar-http/tcp lookup < /tmp/query"])
        .file("/tmp/query", data)
        .allow_tcp("lookup");
    Ok((config, job))
}
```

Each request accepts up to 64 KiB. TCP and HTTP share the response and call
budgets above. Grant only operator-selected services. Avoid general proxies
and privileged local services. A timeout may follow a successful remote write.

## Private Ethernet

A named [Network](unkernel/network.rs) connects native jobs on one host.
Grant a segment in the provider configuration and opt in per job. The guest
can then configure `eth0` and use Linux networking, including TCP and UDP.

```rust,no_run
use cellar_container::unkernel::{Config, Job, Network};

fn private_job(config: Config) -> anyhow::Result<(Config, Job)> {
    let network = Network::default();
    let config = config.allow_network("private", network)?;
    let job = Job::new(["sh", "-ec",
        "ip link set eth0 up; ip addr add 192.0.2.1/24 dev eth0; ip addr show eth0"])
        .network("private");
    Ok((config, job))
}
```

Each segment is a trust boundary. All attached jobs can communicate across
cells. Use distinct segments for isolation. The switch limits each segment
to 64 ports and queues 128 frames per port, up to 2,048 bytes each. Excess
traffic drops. The [integration test](tests/unkernel.rs) exchanges TCP data
between two guests.

There is no built-in gateway, DHCP, DNS or internet route. A host application
can use `Network::attach` to connect a gateway through `EthernetPort`. Enforce
egress policy there. Ethernet traffic does not go through the egress helpers.

## Lifetime and limits

| Concern | Behavior |
| --- | --- |
| State | Events of the same cell and ownership epoch on this host can share a guest. Keep durable progress in cell storage. |
| Start | A second start replaces the guest. The default entrypoint sleeps until signalled. Custom commands and environment variables stay inside the guest. |
| Isolation | Ethernet is opt-in. No host mounts. Only opt-in native volumes persist. Guest programs run as guest root by default. Use trusted workloads. |
| Ownership | An old owner cannot use a new epoch's guest. Already accepted work can finish. The old guest can remain until expiry or host shutdown. |
| Resources | Configure guest count, RAM per guest and hard lifetime with `Config::limits`. Budget for runtime overhead separately. Wasmtime limits each guest to 512 Linux tasks. Guest RAM does not cap host CPU or memory. |
| I/O | Commands, process pipes, terminals, files and guest loopback HTTP. HTTP replies are buffered up to the body limit, including through Workers ports. |
| Controls | HUP, INT, KILL and TERM. No built-in internet routing, automatic VM migration or direct OCI registry pulls. |
| Failure | An interrupted effect can retire the entire guest. A lost response leaves the outcome unknown. Never retry a mutation on that basis. |
| Placement | Direct cells only. This provider cannot fence a shared Raft leader or recover a named sandbox on a different host. |

## Run the qualification

Run the embedded host from the repository root without Node.js.

```sh
python3 tools/qualification/unkernel/fetch.py --distros
cargo nextest run --locked -p cellar-container --features unkernel-wasmtime \
  --test unkernel --run-ignored all --test-threads=1
```

To also test both providers with a JavaScript Durable Object, add Node.js to
`PATH` and run the following commands after fetching the kernel.

```sh
npm ci --prefix tools/qualification/unkernel --ignore-scripts
cargo nextest run --locked -p cellar-container -p cellar-javascript \
  --features cellar-container/unkernel,cellar-javascript/node,cellar-javascript/test-unkernel-wasmtime \
  --test unkernel --run-ignored all --test-threads=1
```

The [upstream SDK](https://github.com/pithings/unkernel) and Linux kernel are
distributed separately. Review their distribution terms before packaging them.
