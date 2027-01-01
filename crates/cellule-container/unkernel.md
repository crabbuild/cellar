<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Disposable Linux guests with unkernel

The native runtime gives a root cell a temporary Linux shell and filesystem using upstream unkernel and Wasmtime.

Status: **Experimental** · [Provider](unkernel/mod.rs) · [Rust test](tests/unkernel.rs) · [Durable Object test](../cellule-javascript/tests/unkernel.rs)

```mermaid
flowchart LR
    C["Cell and durable storage"] --> S["Invocation session"]
    S --> P["Rust provider"]
    P --> R["Wasmtime in the Rust host"]
    P --> N["Supervised Node process"]
    R --> W["Linux in WebAssembly and BusyBox"]
    N --> W
```

The [Rust example](../../examples/native-unkernel/README.md) stores command results in SQLite and reads them after restart.

## Configure the host

Enable `cellule-container/unkernel-wasmtime` (Rust 1.98+). Package the [pinned kernel](../../tools/qualification/unkernel/fetch.py) as a file or with `include_bytes!`. Compile once and share the image. Native execution needs neither Node.js nor Docker.

| Image constructor | Behavior |
| --- | --- |
| `Image::compile_cached(&bytes, directory)` | Verify the kernel on load. Protect the private absolute cache like executable code. Keys cover kernel, CPU profile and rewriter. Guest data stays out. |
| `Image::compile_cached_compute(&bytes, directory)` | Scan RAM on capture. Restore private copy-on-write mappings on Linux and macOS when possible, otherwise copy saved pages. |
| `Image::compile_jit(&bytes, 256)` | Experimental single-CPU acceleration for trusted jobs. No disk cache. |
| `Image::compile_cached_jit(&bytes, directory, 256)` | Reuse the compute kernel cache. Identical blocks in one VM share live native code. Guest translations start cold by default. |

- For repeated trusted jobs, `image.with_jit_translation_cache(8 << 20)?` retains compiled modules in memory across boots. Budget up to 16 MiB extra per image and up to 512 entries. Timing can reveal previous jobs, so keep images separate across trust domains. RAM, instances, tables and budgets remain private. Snapshots exclude the cache.
- Per VM, 1–512 attempts and 2 MiB cumulative Wasm include reinstalls. Exhaustion resumes interpretation. Images count toward 16 MiB until released. Small installs try to reclaim 2 MiB from unused images. ARM64 Linux supports sparse sealed images (one descriptor each). Budget compiler scratch, stores and kernel separately.
- Rebinding starts after 896 stub calls with a promotion threshold of 196,608. Linux ARM64 uses 1,280 and 393,216 to limit pressure from 64 KiB image alignment. Costly translations double the threshold. `with_fast_jit_compilation()?` skips optimization. `with_jit_chaining()?` enables private tables.
- Quick compilation starts at 3 KiB for growing regions, 16 KiB for standalone blocks and 24 KiB for full regions. Without an image translation cache, the full-region cutoff drops to 16 KiB after the VM admits 512 KiB of source.
- Each VM allows 1,024 additional Store bindings until teardown. In `guest_jit_stats()`, `native_bytes` counts cumulative charges, `peak_vm_bytes` peak live bytes, `evicted` inactive images retired under pressure, `chained` tail-call translations, `reused` live VM hits, `cache_hits` image hits, `cache_bytes` retained code, `rebound` task bindings and `binding_limit` capacity fallbacks.

This example uses `anyhow` and reads `unkernel.wasm` from the working directory. Share the provider and pass the cell context to each job.

```rust,no_run
use cellule::sdk::{containers::ExecOutput, Context};
use cellule_container::{
    unkernel::{Config, Image, Job, Unkernel},
    Ownership,
};
use std::sync::Arc;

fn provider() -> anyhow::Result<Unkernel> {
    let bytes = std::fs::read("unkernel.wasm")?;
    let image = Arc::new(Image::compile(&bytes)?);
    let config = Config::wasmtime("JobLog", image, Ownership::LocalChecksAndExpiry)?
        .template_memory_limits(256 << 20, 64 << 20)?;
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

[Each job](unkernel/job.rs) gets a private guest within the provider's capacity. A job leaves existing shells alone. Supply up to 32 distinct absolute file paths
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

For the separate Node backend, enable `cellule-container/unkernel` and use
`Config::new(class, node, package, ownership)`. Supply absolute paths to Node.js
24.20+ and the [installed package](../../tools/qualification/unkernel/package.json).
Both features are opt-in. The selected backend never falls back to the other.

For a reusable shell, open an [adapter session](README.md#choose-a-provider) per event. For
JavaScript or Python, pass the provider to `Source::container_provider`. Declare the
class in the Workers facade's `containers` list for [Durable Objects](../cellule-javascript/tests/support/unkernel.mjs).
No Dockerfile or engine configuration is needed.

## Durable receipts

Use [run_once](unkernel/durable.rs) with a stable key of 1–256 bytes per cell.
Cellule reserves the key in the cell's `unkernel_jobs` table and syncs before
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

[Job::volume](unkernel/job.rs) attaches an optional cell-owned ext4 disk at `/data`. A new name starts empty.

```rust,no_run
use cellule::sdk::Context;
use cellule_container::unkernel::{Job, JobState, Unkernel};

async fn append(compute: &Unkernel, context: &Context) -> anyhow::Result<JobState> {
    let job = Job::new(["sh", "-ec", "echo run >> /data/runs; wc -l < /data/runs"])
        .volume("workspace");
    compute.run_once(context, "batch-42", job).await
}
```

Cellule syncs and stops a successful guest before publishing. Failed, interrupted or stale writers discard their changes.
SQLite shares checksummed 1 MiB regions across up to 64 snapshots per disk and reclaims unused regions.

| API | Per-volume behavior |
| --- | --- |
| `Image::with_data_disk` | Pinned [1–32 GiB template](../../tools/qualification/unkernel/data_disk.py) or built-in 4 GiB disk |
| `Config::volume_limit_mib` | 1–32,768 MiB of changed blocks including ext4 metadata. Above 8 MiB (default), reserve private scratch for verified blocks and new writes. Reads cache one region |
| `Config::volume_retention_mib` | Optional cap on distinct region payloads including snapshots. Excludes SQLite overhead. `ResourceLimit::VolumeRetention` rolls back publication |
| `Unkernel::volume_usage` | Generation, snapshot count and retained bytes |

`run_once` commits disk changes and the receipt together. Check the receipt after a lost reply.
Reconciliation cannot reconstruct a missing disk update. Remote effects such as POSTs remain separate.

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
use cellule::sdk::Context;
use cellule_container::unkernel::{Job, Unkernel};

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

`run_prepared_timed` also measures startup through identity initialization,
excluding file staging, command execution and teardown.

Templates bind to one provider, execution domain, cell and ownership epoch.
Setup must exit zero. Guest slots stay occupied through teardown.

`Config::template_memory_limits(total, per_cell)` caps saved RAM in bytes.
The example allows 256 MiB across the provider and 64 MiB per cell scope
across epochs. Both limits default to unlimited.

| Operation | Effect on retained RAM |
| --- | --- |
| `prepare` or `load_template` | Checks actual saved pages after capture or decode. Each load counts separately. |
| Clone a handle | Shares the charge reported by `Template::retained_bytes`. |
| Invalidate | Blocks new runs. `Unkernel::retained_template_bytes()` counts pages until the last reference releases them. |

A refusal returns `TemplateMemoryLimit::Cell` or `TemplateMemoryLimit::Provider`.
Setup may have had external effects. Existing templates remain usable.
The limits exclude temporary buffers, active guest RAM, metadata, one-use
snapshots and SQLite storage.

Clones get fresh hostnames and Linux entropy.
Processes, files and application RNG state can be duplicated. Keep secrets,
sessions and stateful services out of setup. Request `Job::gateway()` separately
for setup and each restored job. Shared Ethernet, helper grants and volumes
are unavailable. Use a one-use checkpoint for a live session.

## Virtual CPUs

`Image::compile` uses one CPU. Use `Image::compile_with_cpus(&bytes, 2)?`
or `Image::compile_cached_with_cpus(&bytes, &directory, 2)?` to select
1–16 CPUs. Use `unkernel.wasm` for one CPU and the pinned `smp.wasm` from
`fetch.py` for 2–16 CPUs. The latter preserves memory fences on ARM64.
Boot and resume check the CPU set. Older SMP checkpoints have a different kernel digest.

Budget one blocking worker per CPU plus capacity for host work. The
512-task limit applies across the VM. Guest RAM defaults to 96 MiB through
eight CPUs and 256 MiB above eight. Reducing RAM can prevent Linux from
allocating per-CPU storage at boot.

The optional [resource governor](resource-governor.md) caps aggregate RAM,
checkpoint pages and vCPU workers, with a shared CPU timer per guest.

## Durable Linux workspaces

Use a [workspace](workspaces.md) to commit successful commands to cell
SQLite, fork a saved VM or restore it after a change of owner. A fresh claim
fences stale handles. The fleet protects durable writes. A disconnected guest
can continue computing until stopped. Workspaces can request a fresh gateway per command.
Shared Ethernet and writable volumes are excluded.

## Live VM checkpoints

The native backend can preserve guest RAM, running Linux processes and the
disposable root overlay between jobs. Linux parks its tasks at a consistent
point. Cellule retires the original guest before returning the checkpoint.

Before capture, a busy multi-CPU guest gets one park retry after up to 500 ms. A blocking
task allows two more after 1 and 2 seconds. The deadline holds and commands never replay.

```rust,no_run
use cellule::sdk::{containers::ExecOutput, Context};
use cellule_container::unkernel::{Job, Unkernel};

async fn resume_work(compute: &Unkernel, context: &Context) -> anyhow::Result<ExecOutput> {
    let setup = Job::new(["sh", "-ec", "echo prepared > /tmp/session"]);
    let (result, snapshot) = compute.checkpoint(context, setup).await?;
    anyhow::ensure!(result.exit_code == 0);
    compute.resume(context, snapshot, Job::new(["cat", "/tmp/session"])).await
}
```

Cellule omits free and all-zero pages from saved RAM and restores into private memory. Resume consumes the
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

Use `Image::with_distro` for a verified Alpine or Debian [root disk](unkernel/wasm/block.rs).
Each guest writes to a disposable overlay. For custom images,
`Image::with_rootfs(bytes, sha256)` checks a trusted lowercase digest,
EROFS or ext4 magic and the `kwroot` label. Supply compatible userspace and init.

| Image source | `cellule image build` input |
| --- | --- |
| Trusted Dockerfile | Build context directory |
| Local Linux ARM64 image | `--from IMAGE` |
| Docker registry | `--pull --from REGISTRY/REPO@sha256:DIGEST` with optional `--verify-key FILE` for Cosign |

Docker handles registry credentials. Pin the generated disk separately.
`cellule image inspect` verifies the bundle offline. The [PDF example](../../examples/native-unkernel/README.md#extract-text-from-a-pdf)
loads it with `cellule::native_deploy::read_unkernel_root` and `Image::with_rootfs`.

`Job::oci` changes staged file ownership, clears supplementary groups and
switches to the image's non-root `USER` when configured. Bootstrap and
direct `Job::new` commands run as guest root.

The host can grant fixed GET and POST endpoints to selected Wasmtime jobs.

```rust,no_run
use cellule::sdk::{containers::ExecOutput, Context};
use cellule_container::unkernel::{Config, Job, Unkernel};

async fn report(context: &Context, config: Config) -> anyhow::Result<ExecOutput> {
    let config = config
        .allow_get("report", "https://example.org/report")?
        .allow_post("archive", "https://example.org/archive")?;
    let compute = Unkernel::new(config);
    let job = Job::new(["sh", "-ec",
        "/tmp/.cellule-http/get report > /tmp/data; /tmp/.cellule-http/post archive < /tmp/data"])
        .allow_get("report")
        .allow_post("archive");
    compute.run(context, job).await
}
```

Only grant trusted, operator-configured URLs. The [helper](unkernel/wasm/egress.rs)
uses Cellule's host HTTP client and its DNS, TLS and destination policy. Use
a restricted client without ambient credentials.

The guest supplies an alias and,
for POST, up to 64 KiB from stdin as `application/octet-stream`. Each POST
alias permits one upload per job. Use application idempotency keys for remote
mutations. Sending a request and committing the cell are separate operations.

Requests run sequentially, at most eight per job, with up to 256 KiB per response
and 1 MiB total. The helper emits the binary body. Redirects, non-2xx status
and unknown routes fail the job. Keep `/tmp/.cellule-http` free for the helper.

### Outbound TCP

Allow one binary request per alias to a fixed IP and port. Use a trusted
service that reads until EOF and closes its response. This is raw TCP.
Use HTTPS grants when you need TLS. The host opens the connection and
enforces a five-second timeout. The guest gets no DNS or IP route.

```rust,no_run
use cellule_container::unkernel::{Config, Job};

fn lookup(config: Config, data: Vec<u8>) -> anyhow::Result<(Config, Job)> {
    let config = config.allow_tcp("lookup", "192.0.2.10:9000".parse()?)?;
    let job = Job::new(["sh", "-ec", "/tmp/.cellule-http/tcp lookup < /tmp/query"])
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
use cellule_container::unkernel::{Config, Job, Network};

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

Private segments have no default internet route. A host attaching a custom
`EthernetPort` must enforce its own policy.

## Policy-controlled internet gateway

Grant a [Gateway](unkernel/gateway/mod.rs) to `namespace.id_from_name("worker").scope()`.
The host selects the IPs. Each job opts in.

```rust,no_run
use cellule::sdk::Context;
use cellule_container::unkernel::{Config, Gateway, Job, Unkernel};
use std::net::{Ipv4Addr, SocketAddrV4};

fn configure(config: Config, scope: &str, server: Ipv4Addr) -> anyhow::Result<Config> {
    let policy = Gateway::default()
        .allow_tcp("reports.example", SocketAddrV4::new(server, 443))?
        .allow_udp("metrics.example", SocketAddrV4::new(server, 8125))?
        .limits(8, 4 * 1024 * 1024, 1024 * 1024)?;
    config.allow_gateway(scope, policy)
}

async fn fetch(compute: &Unkernel, context: &Context) -> anyhow::Result<Vec<u8>> {
    let job = Job::new(["wget", "-qO-", "https://reports.example/today"]).gateway();
    let output = compute.run(context, job).await?;
    anyhow::ensure!(output.exit_code == 0);
    let usage = compute.network_stats(context)?;
    anyhow::ensure!(usage.bytes_received > 0);
    Ok(output.stdout)
}
```

DHCP sets up IPv4 and DNS locally. Route by IP, transport and port (`allow_tcp_v6` or `allow_udp_v6` for IPv6).
For rotating IPs use `allow_tcp_dns(alias, hostname, port, &ips)` or `allow_udp_dns`. New flows require an allowed IP from a trusted resolver. Open sockets stay pinned.

On pinned TCP routes, `allow_tls_sni(name, address)` checks visible SNI before connecting. Verify TLS in Linux. Inner ECH names and encrypted headers remain opaque.
`allow_http_host(name, address)` accepts one bodyless GET or HEAD with an exact Host per connection. Both require the first flight within 16 KiB. Avoid open proxies.

`revoke_gateway(scope)` cancels active drivers and blocks reuse on this
provider, including after restore. Remote effects can survive revocation.

| Limit | Default |
| --- | --- |
| Concurrent TCP and UDP flows per cell | 16 |
| Combined payload per job | 16 MiB |
| Combined payload per cell per one-second window | 4 MiB |
| UDP payload | 1,472 bytes, no IP fragmentation |

Excess flows are refused. Exceeding a payload budget fails the job. Counters
are cumulative per cell in one provider process and exclude local DNS, DHCP
and protocol headers. Cancellation closes sockets. A remote write can survive
failure. Durable receipts include the configured pins and limits. Shared Ethernet,
helper grants and live session checkpoints cannot use this gateway.

## Lifetime and limits

| Concern | Behavior |
| --- | --- |
| State | Events of the same cell and ownership epoch on this host can share a guest. Keep durable progress in cell storage. |
| Start | A second start replaces the guest. The default entrypoint sleeps until signalled. Custom commands and environment variables stay inside the guest. |
| Isolation | Ethernet is opt-in. No host mounts. Only opt-in native volumes persist. Guest programs run as guest root by default. Use trusted workloads. |
| Ownership | An old owner cannot use a new epoch's guest. Already accepted work can finish. The old guest can remain until expiry or host shutdown. |
| Resources | Configure guest count, RAM per guest and hard lifetime with `Config::limits`. Budget for runtime overhead separately. Wasmtime limits each guest to 512 Linux tasks. Guest RAM does not cap host CPU or memory. |
| I/O | Commands, process pipes, terminals, files and guest loopback HTTP. HTTP replies are buffered up to the body limit, including through Workers ports. |
| Controls | HUP, INT, KILL and TERM. Internet access requires explicit gateway grants. Registry pulls are build-time only. No automatic live migration. |
| Failure | An interrupted effect can retire the entire guest. A lost response leaves the outcome unknown. Never retry a mutation on that basis. |
| Placement | Direct cells only. The fleet must fence ownership and recover SQLite before a new host can restore a [durable workspace](workspaces.md#verify-ownership-transfer). |

## Run the qualification

```sh
python3 tools/qualification/unkernel/fetch.py --distros
cargo nextest run --locked -p cellule-container --features unkernel-wasmtime \
  --test unkernel --run-ignored all --test-threads=1
```

For JavaScript Durable Objects, add Node.js to `PATH` after fetching the kernel.

```sh
npm ci --prefix tools/qualification/unkernel --ignore-scripts
cargo nextest run --locked -p cellule-container -p cellule-javascript \
  --features cellule-container/unkernel,cellule-javascript/node,cellule-javascript/test-unkernel-wasmtime \
  --test unkernel --run-ignored all --test-threads=1
```

The [upstream SDK](https://github.com/pithings/unkernel) and Linux kernel are
distributed separately. Review their distribution terms before packaging them.

Run streaming jobs with `Unkernel::run_isolated` or `Workspace::run_isolated`.
The parent owns policy, accounting and publication. See the
[worker guide](workspaces.md#supervised-process-workers) for limits.
