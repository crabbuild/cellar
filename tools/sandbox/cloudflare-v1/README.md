<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Sandbox SDK 1.x harness

Runs the published `@cloudflare/sandbox` 1.x package, unmodified, on Cellule. Use it
after you change the Cloudflare facade, native process handling, container
networking or R2 storage.

```mermaid
flowchart LR
    Rust[Rust test] --> Host[Cellule host and Node.js]
    Host --> SDK[Published Sandbox SDK]
    SDK --> Exec[Native container exec]
    Exec --> Shim[sandbox-shim in the container]
    Shim -->|Backups and intercepted HTTPS| Helper[Network helper]
    Helper --> Host
```

The SDK version, the helper image and the fixtures are pinned in
[manifest.json](manifest.json), which marks this profile as `partial`. The
[0.12 harness](../compat/README.md) covers the older SDK.

## What each test checks

| Test | Container engine | Checks |
| --- | --- | --- |
| `npm test` | No | Package versions, the lockfile and every pinned file |
| `workers_entrypoints` | No | Named entrypoints, `ctx.exports` and service bindings. The SDK's backup and S3 gateways must refuse a caller without a grant |
| `workers_r2` | No | Backup uploads through the [R2 binding](../../../packages/cellule-cloudflare/r2.md), across a host restart |
| `sandbox_v1` | Yes | Commands, terminals, streamed input and the `Files` API |
| `sandbox_backups` | Yes | Backup and restore, including a host that is killed during an upload |
| `sandbox_https` | Yes | Intercepted TLS, and a new certificate authority for every container run |

## Run without containers

You need Node.js 24 or newer and the pinned Rust toolchain. No Cloudflare account
or Docker is involved.

```sh
npm ci --ignore-scripts --prefix tools/sandbox/cloudflare-v1
npm test --prefix tools/sandbox/cloudflare-v1
cargo test --locked -p cellule-javascript --features node --test workers_entrypoints
cargo test --locked -p cellule-javascript --features node --test workers_r2
```

Each Rust test verifies the pins and bundles the fixtures before it starts.

## Run with containers

Use a disposable Docker or Podman engine that runs linux/amd64 containers with
`runc`. The tests create containers, networks and firewall rules there.

| Variable | Value | Needed by |
| --- | --- | --- |
| `CELLULE_SANDBOX_ENGINE_SOCKET` | Path to the engine's Unix socket | All three |
| `CELLULE_SANDBOX_V1_IMAGE` | Image built from the [Dockerfile](Dockerfile) here | All three |
| `CELLULE_SANDBOX_FENCE_IMAGE` | The fence image: an `nft` binary that sets up the container firewall | All three |
| `CELLULE_SANDBOX_NETWORK_IMAGE` | Image with `nft` and `/opt/cellule-egress/bin/cellule-egress` | `sandbox_backups`, `sandbox_https` |

Images are local IDs, `sha256:` and 64 hex digits, never tags. `cellule build`
makes a fence image for any project that declares containers. The
`primitive-port-egress` target of
[primitive.Dockerfile](../../multi-raft/primitive.Dockerfile) makes the network
helper.

1. Build the Sandbox image and print its ID.

   ```sh
   docker --context YOUR_PRIVATE_CONTEXT build --platform linux/amd64 \
     -t cellule-sandbox-v1:1.0.3 tools/sandbox/cloudflare-v1
   docker --context YOUR_PRIVATE_CONTEXT image inspect \
     cellule-sandbox-v1:1.0.3 --format '{{.Id}}'
   ```

2. Run one test. Replace `sandbox_v1` with `sandbox_backups` or `sandbox_https`
   for the others.

   ```sh
   CELLULE_SANDBOX_ENGINE_SOCKET=/path/to/private/docker.sock \
   CELLULE_SANDBOX_V1_IMAGE=sha256:YOUR_SANDBOX_IMAGE_ID \
   CELLULE_SANDBOX_FENCE_IMAGE=sha256:YOUR_FENCE_IMAGE_ID \
   CELLULE_SANDBOX_NETWORK_IMAGE=sha256:YOUR_HELPER_IMAGE_ID \
   cargo test --locked -p cellule-javascript --features node \
     --test sandbox_v1 -- --ignored --test-threads=1 --nocapture
   ```

A successful run removes its own containers and networks, and fails if any of its
containers is left. `sandbox_backups` runs three host processes that share only the
object store, so the last one restores from saved state alone.

## Read a failure

| Message | Meaning | Do this |
| --- | --- | --- |
| `lock drift`, or `<file> drift` | A pinned input changed | Restore it, or review the change and update its digest in `manifest.json` |
| `Sandbox 1.x build: …` | The fixtures did not bundle | Run `npm run build` in this directory |
| `use an immutable local image ID` | A variable holds a tag | Use the ID from `docker image inspect` |
| `preload matching image` | The engine does not have the image | Build it on the engine behind the socket |
| `Sandbox 1.x image identity mismatch` | The image has another SDK or helper version | Rebuild it from the Dockerfile |
| `<route>: <status>: <body>` | One fixture step failed | The body holds the SDK error. Find the route in [fixture.mjs](fixture.mjs) |
| `process handles survived their explicit retirement` | A process handle leaked | Check the facade's process release path |
| `native host did not join: …` | Shutdown left work behind | Read the stop report in the message |

## Check the fence's memory use

The fence installs firewall rules in a container with a small memory limit. The
probe validates the same rules under that limit and changes no firewall:

```sh
python3 tools/sandbox/fence-cache-probe.py \
  --context YOUR_PRIVATE_CONTEXT \
  --image sha256:YOUR_FENCE_IMAGE_ID
```

It prints the exit code, peak memory and any out-of-memory kill, and fails when the
production rules do not fit. `--require-oom-control` also fails unless the larger,
unscoped rule check runs out of memory.

## What it does not cover

- Choosing an image from application code, snapshots and S3 mounts.
- HTTP/2 and client certificates through the HTTPS interception.
- Hosted Cloudflare, and hosted object stores behind R2.
- Embedded V8. The process API needs Node.js.

Cloudflare documents the [1.0 changes](https://developers.cloudflare.com/sandbox/sdk/migrate/changes-in-1-0/),
the [Files API](https://developers.cloudflare.com/sandbox/reference/files/) and
[container exec](https://developers.cloudflare.com/containers/api/durable-object-container/).
The [package README](../../../packages/cellule-cloudflare/README.md) lists what the
facade supports.
