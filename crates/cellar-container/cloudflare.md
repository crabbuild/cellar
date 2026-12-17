<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Hosted Cloudflare Containers provider

`cloudflare::Cloudflare` connects a Cellar binding to a Container owned by a
Cloudflare Durable Object. It supports asynchronous lifecycle and reconciliation,
bounded exec with binary stdout and stderr, and absolute-path file read, write,
stat and direct-child list. It also supports interactive processes with
terminals, container port readiness and HTTP, incremental response reads, and
filesystem snapshots that a later generation can restore. Guest applications
use the existing portable APIs.

## Configure the host

Deploy the [Worker gateway](../../examples/cloudflare-sandbox-gateway/README.md)
with the image and instance size selected for this workload. Configure the
Worker URL, profile and bearer secret on the Cellar host. Use a distinct stable
namespace for each Cellar installation. This provider requires the gateway from
the same Cellar revision; redeploy the gateway when you upgrade the host.

```rust,no_run
use cellar_container::{cloudflare::{Cloudflare, Config}, Bindings, Ownership};
use std::sync::Arc;

fn configure(worker_url: &str, secret: String) -> anyhow::Result<Bindings> {
    let config = Config::new(
        worker_url,
        "build-fleet",
        secret,
        "cellar-python-v1",
        Ownership::LocalChecksAndExpiry,
    )?
    .binding("builds")?;
    let mut bindings = Bindings::default();
    bindings.insert("builds", Arc::new(Cloudflare::new(config)))?;
    Ok(bindings)
}
```

Use [named provider registration](bindings.md#select-a-host-declared-provider-slot)
from a Python or JS/TS host, or install the provider as the default adapter.
Configure outbound SDK fetch access to the Worker URL. Use HTTPS for a deployed
Worker. The endpoint configuration also accepts explicit loopback HTTP for tests.

## Operations

| Capability | Operations | Behavior |
| --- | --- | --- |
| Lifecycle | `start`, `running`, `reconcile`, `destroy` | One Durable Object reservation per binding generation |
| Bounded commands and files | `exec_output`, `file.*` | Up to 1 MiB per call; files use Python 3 in the image |
| Interactive processes | `exec`, `exec.read_stdout` / `read_stderr` / `write` / `close_stdin` / `wait` / `kill` / `info` | Streams stay in the generation's Durable Object; the guest holds an invocation-local ID |
| Terminals | `pty` on `exec` and `exec_output`, `exec.resize` | stderr merges into stdout with CRLF line endings; the image needs `/bin/sh` |
| Ports | `port.wait_ready`, `port.fetch`, `port.fetch_stream`, `response.read` / `cancel` | Plain HTTP to the container port; redirects are returned, not followed |
| Snapshots | `snapshot`, and `snapshot` in start options | Filesystem only; restores into a new generation |

Raw TCP, WebSocket forwarding, container signals, `monitor`, inactivity
controls and outbound interception are not offered and refuse before any effect.

### Interactive processes

A process, terminal or response stream lives in the Durable Object of the
generation that opened it. The guest receives a small ID that is valid only in
the invocation that opened it, as for native handles. Each invocation may hold
32 handles. The gateway cannot see an invocation end, so it keeps a handle
until it is released, two minutes pass without a call, the sandbox is destroyed
or Cloudflare restarts the Durable Object. A sandbox generation keeps at most
64 handles; beyond that, a new handle replaces an idle one, finished work
first and then the least recently used. Releasing a handle closes its streams
but does not kill the process.

Reads and waits repeat bounded gateway requests until bytes, end of stream,
exit or readiness, so a quiet process does not fail a read. The provider timeout
bounds each request, not the whole wait. Opening a process, writing stdin,
signals, resizes, port calls and snapshots count as activity for idle
supervision; reading output does not.

Cloudflare applies a requested terminal size shortly after the process starts,
so a program that reads the size at startup could see 0×0. The gateway starts
terminal commands through `/bin/sh`, which waits up to about a second for the
size and then replaces itself with the command. The PID, signals and exit
status belong to the command.

Cloudflare runs every process with root's capabilities. The exec `user` option
sets file ownership and is not a security boundary inside the sandbox.

### Ports

`port.wait_ready` reports a port as ready only when a non-loopback socket in
the container listens on it. Cloudflare's port proxy accepts connections before
anything listens, so the gateway reads `/proc/net/tcp` and `/proc/net/tcp6`
with `cat` instead of probing a connection. Services bound only to `127.0.0.1`
are not reachable through the port proxy and never become ready.

### Snapshots

`container.snapshot` captures the running container's root filesystem, not its
processes or memory, and the container keeps running. Pass the returned ID as
`snapshot` in a later `start` to restore that filesystem in place of the image;
the entrypoint runs again. Cloudflare ties a snapshot to the image it was taken
from, so redeploying the gateway image invalidates older snapshots for restore.

Snapshots are a Cloudflare public beta. Cloudflare keeps each snapshot for 30
days after it was created or last restored, up to 20 GB. The gateway cannot
delete snapshots; remove them with `cf containers snapshots delete <ID>` or the
Containers REST API. A snapshot is a copy of sandbox data outside Cellar's
storage: treat its ID as sensitive.

## Operation and lifetime limits

- Each start reserves a fresh Durable Object identity. The gateway verifies the
  reservation and container label. Inspection and reconciliation never start
  a container. Once a generation is destroyed the gateway retains a small
  tombstone so a delayed create cannot reopen it.
- The default lifetime is five minutes. The Worker stores the deadline before
  starting compute and schedules a Durable Object alarm to destroy it. The
  deadline blocks new commands even if the alarm runs late. Cloudflare may
  stop an inactive container sooner. A failed restore reports the generation
  as stopped.
- Cloudflare outbound internet requires both the host and gateway opt-ins and
  an explicit start option. The gateway always uses its configured image and
  instance type. Start environment goes to the entrypoint, while each exec
  supplies its own environment. Cloudflare exec inherits the startup `PATH`.
- Each exec, file transfer, stdin write, port request or response chunk carries
  up to 1 MiB, with lower limits set by the host or caller. A command deadline
  requests termination of the launched process. Descendants may survive until
  container teardown.
- The configuration explicitly selects local ownership checks and expiry.
  Accepted remote work can outlive an ownership change. Register the provider's
  [maintenance backend](supervision.md) for Cellar-managed inspection and
  cleanup. Treat a lost mutation response as uncertain and call `reconcile()`.

## Live qualification

`tests/cloudflare_live.rs` drives a real Cellar node through this provider
against a deployed gateway. It covers lifecycle, buffered and terminal exec,
binary files, interactive processes, signals, ports, response streams, a
snapshot restored into a new generation, and recovery by a replacement Cellar
host. It is ignored by default because it creates billable containers and a
snapshot:

```sh
CELLAR_CLOUDFLARE_GATEWAY=https://<worker>.<subdomain>.workers.dev/ \
CELLAR_CLOUDFLARE_TOKEN_FILE=/path/to/gateway-secret \
cargo nextest run -p cellar-container --test cloudflare_live --run-ignored ignored-only
```

The run prints the snapshot ID it created; delete it afterwards.

The gateway uses the [Durable Object Container API](https://developers.cloudflare.com/containers/api/durable-object-container/).
See the [provider matrix](compatibility.md) for evidence and available operations.
