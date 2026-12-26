<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Durable Linux workspaces

Run a sequence of Linux commands in a cell, fork the committed VM and
recover it from SQLite when the host changes.

```text
workspace → successful command → cell SQLite → next owner
                                      ├──────→ isolated fork
                                      └──────→ reusable template
```

## Create, fork and recover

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

For an event-scoped [sandbox](unkernel/workspace/sandbox.rs), use
`sandbox(context, name)` to create or reclaim a workspace in one transaction.
Reopening supersedes old handles. Use `into_workspace()` for warm reuse across
events. File reads, metadata and listings leave the generation unchanged.
A successful file write publishes a new generation.

```rust,no_run
use cellar::sdk::Context;
use cellar_container::unkernel::{Job, OutputChunk, Unkernel};
use std::time::Duration;

async fn report(compute: &Unkernel, ctx: &Context) -> anyhow::Result<Vec<u8>> {
    let mut sandbox = compute.sandbox(ctx, "report").await?;
    sandbox.write_file("/tmp/name", b"Cellar").await?;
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

The native [command options](unkernel/command.rs) also work with disposable
and prepared jobs. Use `env` and `user` to set the guest environment and user.
Stdin and input files share 1 MiB. Streamed frames keep the combined output
budget and replace buffered output. Drain concurrently. Each pipe keeps its
own ordering.

Already delivered bytes can outlive a failed command. Wait for
the final result before assuming a commit. Use buffered output with `run_once`.
Command deadlines include pipe backpressure and exclude setup and persistence.

## Commit and ownership

A zero exit publishes a compressed, encrypted VM checkpoint and advances the
generation in a single SQLite transaction. Cellar waits for storage sync.
A nonzero exit discards the guest. A lost acknowledgement can follow a commit.
Reopen and inspect the generation before considering a retry. Call outside
storage transactions. Sync also covers earlier writes.

Each open replaces the previous claim. Publication checks the cell, epoch,
claim and generation. The fleet must fence writes to the authoritative cell
database. A disconnected VM may still compute locally until stopped.

External
network grants, the internet gateway, Ethernet and writable volumes are excluded. Keep background
processes quiescent between commands. Recovery restores the last committed
command boundary. Uncommitted background activity can disappear.

## Hibernation and retention

Idle guests retire after 30 seconds by default, on slot pressure or at the
guest lifetime limit. Set `Config::workspace_idle_timeout` to zero for
immediate retirement.

Forks and durable templates share the committed artifact.
A new successful command writes a full replacement. Budget SQLite and replica
capacity for each retained generation. Deleting the last reference releases
its chunks. Loaded templates remain valid until invalidated or dropped.
Cloning duplicates process state and secrets. Use trusted workloads.

## Verify ownership transfer

The [fleet test](tests/support/workspace_transfer.rs) isolates an owner from
its store until its lease expires. The next owner restores a two-CPU VM,
checks the guest file against the prior SQLite receipt and rejects a stale
conditional write. The [transfer harness](../../tools/qualification/unkernel/workspace_transfer.py)
copies a synthetic development store between hosts. It exercises sequential
recovery. It does not simulate simultaneous cloud clients.

See the [runnable example](../../examples/native-unkernel/README.md#fork-and-recover-a-linux-workspace)
and [runtime options](unkernel.md#virtual-cpus).
