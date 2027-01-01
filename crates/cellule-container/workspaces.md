<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Durable Linux workspaces

Run a sequence of Linux commands in a cell, fork the committed VM and
recover it from SQLite when the host changes.

```text
workspace → successful command → cell SQLite → next owner
                                      ├──────→ isolated fork
                                      └──────→ reusable template
```

For automatic recovery, resource-aware node weights and the sandbox CLI, see
[managed sandboxes](managed-sandboxes.md).

## Create, fork and recover

Configure the same secret random `Config::checkpoint_key`, pinned kernel,
root image, CPU count and guest memory size on every eligible host. Keep one
[workspace handle](unkernel/workspace/mod.rs) on the owning cell. Pass
the current event context on each call. Use `create_workspace` once and
`workspace` to recover after activation or ownership transfer.

```rust,no_run
use cellule::sdk::Context;
use cellule_container::unkernel::{Job, Unkernel};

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

For an event-scoped [sandbox](unkernel/workspace/sandbox.rs), use
`sandbox(context, name)` to create or reclaim a workspace in one transaction.
Reopening supersedes old handles. Use `into_workspace()` for warm reuse across
events. File reads, metadata and listings leave the generation unchanged.
A successful file write publishes a new generation.

```rust,no_run
use cellule::sdk::Context;
use cellule_container::unkernel::{Job, OutputChunk, Unkernel};
use std::time::Duration;

async fn report(compute: &Unkernel, ctx: &Context) -> anyhow::Result<Vec<u8>> {
    let mut sandbox = compute.sandbox(ctx, "report").await?;
    sandbox.write_file("/tmp/name", b"Cellule").await?;
    let (tx, mut rx) = tokio::sync::mpsc::channel(4);
    let job = Job::new(["sh", "-ec", "cat name; cat > note"])
        .cwd("/tmp")
        .stdin(b"saved")
        .timeout(Duration::from_secs(5))
        .stream_to(tx);
    let drain = async {
        while let Some(chunk) = rx.recv().await {
            if let OutputChunk::Stdout(bytes) = chunk {
                println!("{}", String::from_utf8_lossy(&bytes));
            }
        }
    };
    let (result, ()) = futures_util::future::join(sandbox.run(job), drain).await;
    anyhow::ensure!(result?.exit_code == 0);
    sandbox.read_file("/tmp/note", 4096).await
}
```

Disposable and prepared jobs accept the same [command options](unkernel/command.rs),
including `env` and `user`. Stdin and input files share 1 MiB. Streaming replaces
buffered output and retains the combined limit. Drain both pipes concurrently.
Each preserves its own order.

Use `write_file_stream(path, length, receiver)` and `read_file_stream(path, maximum, sender)`
with bounded Tokio channels of `Vec<u8>`. Pump the other end concurrently.
Upload nonempty chunks up to 1 MiB and drop all senders at EOF. Only the exact
declared size commits. Downloads preserve the generation. The transfer limit
is 256 MiB, subject to guest disk capacity. Discard partial results on error.

Wait for the final result to confirm a commit. Use buffered output with `run_once`.
Command deadlines include pipe backpressure and exclude setup and persistence.

[Managed sessions](unkernel/workspace/session.rs) serialize regular file calls on one [guest process](unkernel/wasm/session_files.S).
Its first use needs writable, executable `/tmp` and `/proc`. It exits before fork or commit and restarts on demand.

| Session API | Behavior |
| --- | --- |
| `session.write_file(ctx, path, bytes)` | Stages up to 1 MiB in mode 0600. Only `session.commit(ctx)` publishes changes. |
| `session.read_file(ctx, path, maximum)` | Reads up to 1 MiB. Both file calls refuse final symlinks and discard the session on transfer failure. |
| `session.create_shared_file(ctx, name, size)` | Creates a new Linux `/dev/shm` file in mode 0600. Use one filename and at most 16 MiB. |
| `session.write_shared_file_at(ctx, name, offset, bytes)` | Replaces an existing range of at most 1 MiB without resizing the file. |
| `session.read_shared_file_at(ctx, name, offset, len)` | Reads exactly `len` bytes, up to 1 MiB, through the Linux kwshm driver. |
| `Terminal::new(WindowSize::new(100, 30)?)` | Requests a Linux PTY with merged binary output. Resize with `resize_window`. Both `read_terminal` and `read_terminal_into` preserve any unread tail. |
| `GuestTcp::read_exact(ctx, length)` | Reads a 1–65,536 byte record within one deadline. Premature EOF fails the session. Use `read_into` for partial reads into a reusable buffer. |
| `session.console(ctx)` | Use `read` to poll or `next_output` to wait for the latest 64 KiB and loss count. `write_input` queues up to 4 KiB for the system console. `resize` sets rows and columns. |

Enable [shared files](unkernel/wasm/shm.rs) with `Image::with_shared_files()` on every
embedded Wasmtime host. Each call pins guest pages, copies bytes and closes the export.
Synchronize writers. A guest error discards the session. Files follow VM snapshots.
The device excludes KWSNAP1 and isolated workers.

Managed processes accept Linux signal numbers 1–15 and 17–31 through `signal`.
Input and resizing require `Config::allow_interactive_console()`. The base
image runs a privileged guest shell on this device. Input may echo. Use a PTY
for ordinary process interaction.

Treat output as sensitive and untrusted. Provide fresh cell authority for
every operation. Drain the PTY, wait for exit and drop the console handle
before forking or committing. Dropping a running process discards the session.

## Disposable WASI commands

The [guest WASI service](unkernel/wasm/wasi/mod.rs) runs a trusted wasm32
command through Linux kwwasi on a fresh base guest.

```rust
use cellule::sdk::{containers::ExecOutput, Context};
use cellule_container::unkernel::{Unkernel, WasiProgram};

async fn run(compute: &Unkernel, ctx: &Context, program: &WasiProgram) -> anyhow::Result<ExecOutput> {
    compute.run_wasi(ctx, program, ["binary"], vec![0, 255, 10]).await
}
```

Call `WasiProgram::compile` once during trusted host setup. Only Preview 1
arguments, environment, standard I/O and exit are linked. No host descriptors,
guest file imports, sockets or threads are available. Programs are limited to
512 KiB of code, 16 MiB of memory, 50 million fuel units and 64 KiB of output.
Linux CPU time governors are incompatible with this mode.

Use `WasiProgram::compile_with_inputs` for a command that needs immutable
files. Each invocation supplies a fresh grant. Linux opens exact relative
names beneath the virtual preopen `/mnt/input`. The grant permits up to
128 entries including directories, 64 MiB total and 64 open files or directories.

```rust
use cellule::sdk::{containers::ExecOutput, Context};
use cellule_container::unkernel::{Unkernel, WasiProgram};

async fn read(compute: &Unkernel, ctx: &Context, program: &WasiProgram) -> anyhow::Result<ExecOutput> {
    let files = [("data/report".to_owned(), b"hello".to_vec().into())];
    compute.run_wasi_with_inputs(ctx, program, ["data/report"], vec![], files).await
}
```

The [file imports](unkernel/wasm/wasi/files/mod.rs) allow directory listing,
metadata, read, positional read (`fd_pread`), seek, tell and close. Subdirectories inherit bounded rights.
For a fresh writable `/tmp`, use [compile_with_scratch and run_wasi_with_scratch](../../examples/native-unkernel/wasi.md).
Grant up to 8 MiB and 128 scratch entries. Scratch `fd_pwrite` preserves the cursor and refuses append mode. Inputs stay immutable.
Neither profile grants arbitrary Linux paths, host files or sockets.

For compute commands, `WasiProgram::compile_threaded` links `wasi.thread-spawn`
and Preview 1 `proc_exit`. Up to three children share at most 4 MiB of fresh
`env.memory` with the main instance. The caller schedules the four fibers
cooperatively with 12.5 million fuel units each. A trap or process exit
ends the group.

This profile excludes blocking atomic waits, active data,
start sections, argument imports and descriptors. The
[example command](tests/support/wasi_command.rs) returns its sum as an exit code.

## Shared guest files

`Job::read_only_inputs` supplies immutable files at `/mnt/input`.
Use relative paths for nested files. For a writable tree use `Unkernel::run_shared(context, name, job)`.
After a successful command and unmount the cell publishes changed rows and
a new generation. The default limit is 128 entries and 8 MiB.

For a larger private tree, use `run_shared_with_limits`. An existing tree
must fit the limits on every run. The maximum is 4,096 entries and 64 MiB,
with up to 8 MiB per file.

```rust,no_run
use cellule::sdk::{containers::ExecOutput, Context};
use cellule_container::unkernel::{Job, ShareLimits, Unkernel};

async fn list(compute: &Unkernel, ctx: &Context) -> anyhow::Result<ExecOutput> {
    let limits = ShareLimits::new(1024, 16)?;
    let job = Job::new(["ls", "-R", "/mnt/input"]);
    compute.run_shared_with_limits(ctx, "build", job, limits).await
}
```

Files above 1 MiB use [checksummed chunks](unkernel/share_rows.rs). Unchanged
chunks stay in SQLite. Size each worker for the full tree, metadata and guest RAM.
The [restart test](tests/support/shared_tree.rs) checks rollback, link promotion
and preservation of unchanged files.

Paths allow 32 components. Empty directories persist. Removed entries count
until unmount. Concurrent generation changes prevent publication.

- Private symbolic links cost up to 4095 UTF-8 bytes per target. Linux can
  resolve them outside the share inside the guest. Cellule never follows them.
- The guest can change ordinary permission bits on private files and
  directories. Modes follow the inode through renames, hard links and
  successful commits. The mount root and host grants keep fixed permissions.
- Hard links share private file or symlink data. Each name counts toward the entry limit.
  Appends use the shared length under lock. Host grants exclude links and special files.

On Unix, `Job::host_files` accepts an open directory and explicit relative
paths to existing regular files, such as `reports/summary.csv`. Only the
listed files and their parent directories appear under `/mnt/input`.
Parents count toward the 128 entries. The host pins each file before launch
and refuses links and paths that cross onto another filesystem.

Use `Job::host_directory(&root, false)` to include all files, even hidden ones,
and empty directories. The 128-entry and 8 MiB limits apply to the whole tree.
Names are fixed at setup. The guest cannot create, remove or rename host entries.
Writable host grants are live. Changes can survive cancellation and failure.
Keep host grants out of receipts, templates, workers and portable workspaces.

## Commit and ownership

A zero exit publishes a compressed, encrypted VM checkpoint and advances the
generation in a single SQLite transaction. Cellule waits for storage sync.
A nonzero exit discards the guest. A lost acknowledgement can follow a commit.
Reopen and inspect the generation before considering a retry. Call outside
storage transactions. Sync also covers earlier writes.

Each open replaces the previous claim. Publication checks the cell, epoch,
claim and generation. The fleet must fence writes to the authoritative cell
database. A disconnected VM may still compute locally until stopped.

Shared Ethernet, helper grants and writable volumes are excluded. Keep
background processes quiescent between commands. Recovery restores the last
committed command boundary.

Set a [gateway policy](unkernel.md#policy-controlled-internet-gateway) for
the cell **before creating the base**. Linux enumerates devices at first boot.
A base created without a configured gateway needs rebuilding to gain eth0.
Setup and each subsequent command must request access independently.

```rust,no_run
use cellule::sdk::Context;
use cellule_container::unkernel::{Job, Unkernel};

async fn prepare(compute: &Unkernel, ctx: &Context) -> anyhow::Result<()> {
    let fetch = Job::new(["wget", "-O", "/tmp/input", "http://mirror.test/data"])
        .gateway();
    let template = compute.prepare(ctx, fetch.clone()).await?;
    let offline = Job::new(["wc", "-c", "/tmp/input"]);
    let result = compute.run_prepared(ctx, &template, offline).await?;
    anyhow::ensure!(result.exit_code == 0);
    let mut workspace = compute.create_workspace(ctx, "reports").await?;
    anyhow::ensure!(workspace.run(ctx, fetch).await?.exit_code == 0);
    Ok(())
}
```

The example requires an explicit TCP pin for `mirror.test` on port 80.
Only boot DHCP is serviced for an offline base. Each online command starts
from committed state with a fresh switch, lease and current cell policy.
The host closes its sockets and takes the guest link down before capture.
Online workspace commands retire the VM.

Remote effects can survive failure.
Do not keep guest network clients, cached DNS results or credentials in
templates. See the [restart and revocation test](tests/support/gateway_resume.rs).

### Wisp relay routes

`Gateway::allow_wisp_tcp` and `allow_wisp_udp` bind one guest DNS name and
port to a fixed IP endpoint via a trusted Wisp v1 relay. Use a private WSS
URL without credentials or query parameters. Plain WebSocket transport is
limited to IPv4 loopback. The relay sees plaintext application traffic
unless the guest uses its own end-to-end encryption.

Each flow owns a WebSocket. TCP uses Wisp credit without guaranteed half-close.
UDP preserves datagrams. Cell limits cover both directions and exclude framing.
Fragmented binary messages support 64 KiB of data per packet.
Wisp v2 negotiation and direct connection fallback are unavailable.

## Hibernation and retention

Idle guests retire after 30 seconds by default, on slot pressure or at the
guest lifetime limit. Set `Config::workspace_idle_timeout` to zero for
immediate retirement.

Use `compute.sandbox_from_template(ctx, "trial", "base").await?` to start a
durable sandbox from a template saved in the same cell. The destination
must be new. A missing template or occupied name leaves existing claims
unchanged. The sandbox starts at generation one. After a restart, reopen
it with `compute.sandbox(ctx, "trial").await?`. First use checks the
checkpoint before boot. Each online command uses the current policy.

Use `main.fork_many(context, &["trial-a", "trial-b"]).await?` to create
1–64 forks with one transaction and sync. The sandbox method takes only the
names. All names must be distinct and unused. Forks and saved templates share
the committed checkpoint until they diverge. Each guest gets private RAM.

| Event | Storage and memory |
| --- | --- |
| Small write | One authenticated delta carries only changed 64-byte lines in each affected 4 KiB page, including clears. |
| Large write | High churn, a delta over 1 MiB or no usable base triggers a new full checkpoint. Budget for full copies in SQLite and replicas. |
| Recovery | Verify one base and at most one delta. Reopened forks in the same cell and epoch can share up to 64 MiB of immutable base pages per resident VM. Each restore checks the stored bytes. |
| Retention | `Config::workspace_retention(names, bytes)` caps workspace and template names together and sealed bytes per cell. Shared bases count once. Exceeding either limit rolls back publication. Remote effects may survive. Recovery and deletion remain available. |
| Deletion | The last reference releases the stored data. Loaded templates remain valid until invalidated or dropped. |

The line mask changes the authenticated delta format. Earlier page-only deltas
will fail authentication. Full checkpoints and portable tickets are unchanged.

Sparse workspace and fork payloads of at least 1 MiB before line filtering use a single Zstandard
frame with a 256 KiB window. Smaller changes and portable tickets use DEFLATE.
The authenticated envelope selects the decoder. Upgrade every reader before
publishing Zstandard checkpoints to other hosts.

Forks restore a private copy-on-write mapping and replay any delta when possible.
The serialized format stays independent of host mappings.

- Tracked profiles mark 4 KiB writes from CPUs and devices. After parking, only
  clean pages reused without reading count toward `reused_bytes`.
- Compute scans all live pages (`read_bytes`) and shares equal pages with a
  resident base under the same budget. A full save can copy borrowed pages
  into independent sparse storage if a new mapping would exceed that budget.
- For 2–16 vCPUs, try `Image::compile_cached_compact(&kernel, &cache, cpus)`
  with a private absolute cache path. This experimental [profile](unkernel/wasm/compact.rs)
  shares one 64 KiB dispatch page per VM across separate task Stores.
  For one vCPU, `Image::compile_cached_compact_compute(&kernel, &cache)` uses the same dispatch and scans live pages on capture. Both exclude guest JIT blocks.
- Fresh SMP boots set `rcutree.jiffies_till_first_fqs=0` and keep unbound Linux kernel workers on guest CPU 0
  with `workqueue.unbound_cpus=0`. User tasks retain all vCPUs. Restores preserve guest settings.
  Compact profiles rebuild the dispatch page from the verified kernel.
- Same-account saves reuse charged pages and record explicit clears. Changing
  more than half the retained RAM triggers a full checkpoint.

Use `last_checkpoint()` on a workspace or sandbox for the most recent
acknowledged capture time, bytes read and nonzero bytes reused. Capture time
excludes encoding and storage sync. `last_publication()` also reports
sealing, SQLite publication and sync times, sealed bytes and whether the
write was incremental. Both observations are local to the handle. See the
[load test](tests/support/incremental.rs).

Each explicit template load counts toward the provider’s [template RAM limits](unkernel.md#prepared-linux-templates).
A refused load leaves the durable template intact.
Cloning duplicates process state and secrets. Use trusted workloads.

### Offline KWSNAP1 exchange

For offline exchange, opt in for one trusted scope. Pick either
[one-use checkpoints](unkernel/kwsnap/mod.rs) or
[reusable templates](unkernel/kwsnap/templates.rs) per provider.

| Operation | Boundary |
| --- | --- |
| `Config::kwsnap1` | The native checkpoint example uses `checkpoint kwsnap-save DATA_DIR FILE` and `checkpoint kwsnap-resume DATA_DIR FILE TRUSTED_DIGEST_FILE`. Provision the digest as 32 raw bytes. SQLite claims each digest before execution. |
| `Config::trusted_template_exchange` | Enables reusable offline setups only. Workspace and gateway templates cannot be exported. |
| `export_kwsnap1` | Returns replayable plaintext guest RAM. Keep it private. |
| `import_kwsnap1` | Binds a template to the current cell. Pin its SHA-256 digest independently through a trusted publisher. Never accept the digest and file together from a tenant. |

Use the pinned Wasmtime base initramfs with matching CPU count (1–16), RAM,
Linux banner, default console and idle vsock. Append `smp.wasm CPUS` to both SMP commands. Disks, mounts,
networking, open TTYs, queued input and other devices are refused.

One-use checkpoints require raw bytes. Reusable templates also accept a single
Zstandard frame with up to an 8 MiB window. Use `export_kwsnap1_zstd` for
compressed export and pin the exact compressed bytes before import.
The file carries no Cellule ownership records.
Use authenticated Cellule checkpoints for durable recovery.

The paired release check uses the same kernel on both sides. WasmKernel
resumes a tagged Linux process and creates a successor. Cellule then resumes
the successor from WasmKernel's snapshot. Both raw files stay on the runner.

## Supervised process workers

The [worker](../../examples/native-unkernel/worker.rs) starts a fresh process
per command. Match `worker.with_profile(cpus, memory_mib)?` to the provider's
base image. The default is one vCPU and 96 MiB. The maximum is 16 vCPUs and
1 GiB. Budget for the checkpoint and private pipe buffers separately.

`worker.with_root(path, image)` checks the operator's root against the provider.
Fresh isolated jobs can attach a volume with up to 32 MiB of changed blocks.
Durable workspaces exclude writable volumes.

```rust,no_run
use cellule::sdk::Context;
use cellule_container::unkernel::{IsolatedWorker, Job, Workspace};
use tokio::sync::mpsc;

async fn save(ctx: &Context, ws: &mut Workspace, worker: &IsolatedWorker,
              size: usize, chunks: mpsc::Receiver<Vec<u8>>) -> anyhow::Result<()> {
    let job = Job::new(["sh", "-ec", "cat >/tmp/value"]).stdin_stream(size, chunks)?;
    let result = ws.run_isolated(ctx, worker, job).await?;
    anyhow::ensure!(result.exit_code == 0);
    Ok(())
}
```

Send concurrently and close the sender at EOF. Drain `Job::stream_to`
concurrently for live stdout and stderr. A sandbox can also use
`write_file_stream_isolated` and `read_file_stream_isolated` for files up
to 256 MiB. Discard partial output if the operation fails.

Only zero exits can commit after an ownership check. The worker returns
hibernated. External effects may survive failure. Avoid automatic retries.

## Verify ownership transfer

The [fleet test](tests/support/workspace_transfer.rs) expires the owner's lease.
Each successor sets placement from its RAM and CPU budgets, restores a managed
sandbox and a two-CPU VM, then rejects stale writes.

To [fork across hosts](unkernel/workspace/fork.rs), authorize both endpoints.
Call `source.export_fork(ctx, destination_scope, "trial")`, transfer the
encrypted bytes, then call `provider.import_fork(ctx, "trial", source_scope,
source_name, bytes)` in the destination cell. Await each call. Use distinct
cells of the same class with the same deployment key and guest profile.

The destination starts at generation one. SQLite records each consumed
transfer even after workspace deletion. An export includes guest secrets
and process state. Use trusted storage and rotate copied credentials.

The [transfer harness](../../tools/qualification/unkernel/workspace_transfer.py)
moves a synthetic replica and a separate sealed fork. The [fork test](tests/support/fork_transfer.rs)
uses fresh databases. Concurrent cloud clients require separate qualification.

See the [runnable example](../../examples/native-unkernel/README.md#fork-and-recover-a-linux-workspace)
and [runtime options](unkernel.md#virtual-cpus).

### Private sandbox service

Build `cargo build --locked -p cellule-container --features unkernel-wasmtime --bin cellule-sandboxd --example unkernel-worker`.
Run `cellule-sandboxd DATA_DIRECTORY` with these host settings for trusted workloads.

| Setting | Purpose |
| --- | --- |
| `CELLULE_SANDBOX_KERNEL`, `CELLULE_UNKERNEL_CACHE` | Pinned Wasm file and private absolute compiler cache |
| `CELLULE_SANDBOX_WORKER` | Absolute companion path, required for execution and file transfers |
| `CELLULE_SANDBOX_KEY_FILE` | Durable checkpoint key as 64 hex digits |
| `CELLULE_SANDBOX_GRANTS_FILE` | Absolute path to a private JSON array, reloaded for each request |
| `CELLULE_SANDBOX_TLS_BIND` | Optional private IP and port for TLS 1.3, with PEM chain and key in `CELLULE_SANDBOX_TLS_CERT_FILE` and `CELLULE_SANDBOX_TLS_KEY_FILE` |

Each grant has a `subject`, a `cell`, a `token_sha256` hex digest of a random bearer token and a `permissions` array.
Choose from `create`, `inspect`, `execute`, `upload`, `download`, `fork`, `hibernate` and `destroy`.
Execution can access every guest file. Grant it only to trusted users of the entire cell.
Rotate by atomically replacing the file. Previously admitted operations may finish.

Use the existing Rust client or `cellule sandbox --endpoint` with the printed URL, replacing `project` with the authorized cell.
The service accepts POST at `/v1/{cell}` and reports liveness at `/healthz`.
HTTP stays on numeric loopback. TLS proxies into that same authenticated local listener.
The [smoke test](../../examples/native-unkernel/sandbox_smoke.py) exercises live rotation and process recovery.
