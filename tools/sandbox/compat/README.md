<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Workers and Sandbox SDK 0.12 harness

Checks the Cloudflare facade against published `@cloudflare/containers` and
`@cloudflare/sandbox` 0.12 packages and unmodified example applications. Start here
after you change `packages/cellule-cloudflare`.

```mermaid
flowchart LR
    Pins[Pinned packages, examples and image] --> Verify[inventory.mjs verifies them]
    Verify --> Build[build.mjs bundles the fixtures]
    Build --> Peer[Native tests with a local engine stand-in]
    Build --> Image[Opt-in test with the real image]
```

The pins live in [manifest.json](manifest.json). The
[1.x harness](../cloudflare-v1/README.md) covers the newer Sandbox SDK.

## Verify the pins

This reads and bundles the packages without running their code. It needs Node.js 24
or newer and starts no container.

```sh
npm ci --ignore-scripts --prefix tools/sandbox/compat
npm run inventory --prefix tools/sandbox/compat
npm test --prefix tools/sandbox/compat
```

`inventory` prints the packages, the image and the runtime modules that they import.
Its output always says `"conformance": "not_run"`, because matching files are not a
working application.

## Run the native tests

These start a real Cellule host and Node.js. A local stand-in plays the container
engine, so you need neither Docker nor an account.

```sh
cargo test --locked -p cellule-javascript --features node --test workers_module
```

| Test | Checks |
| --- | --- |
| `workers` | Storage, SQL cursors, RPC, concurrency gates and container startup |
| `workers_module` | HTTP routing, container lifecycle, sleep and wake |
| `workers_inputs`, `workers_writable` | Streams passed into and out of RPC methods |
| `workers_messages` | `Request` and `Response` objects in RPC |
| `workers_streaming` | Streamed HTTP between Workers, objects and containers |
| `workers_websocket`, `workers_upgrades` | WebSockets to container ports, and forwarded upgrades |

Each test bundles its fixture again, so it never runs an old build. `workers` also
covers embedded V8 when you add the `embed` feature.

## Run the pinned image

`sandbox_image` runs the real Sandbox container. Use a disposable Docker or Podman
engine, because the test creates containers, networks and firewall rules.

1. Pull the pinned image. Also load a fence image, the firewall helper that `cellule
   build` makes for any project that declares containers.

   ```sh
   docker --context YOUR_PRIVATE_CONTEXT pull --platform linux/amd64 \
     "$(node -p 'require("./tools/sandbox/compat/manifest.json").image.reference')"
   ```

2. Point the test at the engine:

   ```sh
   CELLULE_SANDBOX_ENGINE_SOCKET=/path/to/private/docker.sock \
   CELLULE_SANDBOX_FENCE_IMAGE=sha256:YOUR_FENCE_IMAGE_ID \
   cargo test --locked -p cellule-javascript --features node \
     --test sandbox_image -- --ignored --test-threads=1 --nocapture
   ```

It runs commands, files, background processes, streamed output and preview URLs
through the published SDK, then checks Cellule's own file API against the same
image. One case selects the SDK's RPC transport with `SANDBOX_TRANSPORT=rpc`.

Afterward it removes the networks that it labelled, and fails if one of its
containers is left. Nothing else on the engine is touched.

## Read a failure

| Message | Meaning | Do this |
| --- | --- | --- |
| `Dependency lock changed`, `Published package identity changed` | An install differs from the pins | Run `npm ci` again, or review the upgrade |
| `Input identity changed`, `Upstream blob changed` | A pinned file was edited | Restore it. Files in `fixtures/celld` stay as published |
| `Published SDK dependency/import graph changed` | The packages import something new | Check that the facade provides it, then update the manifest |
| `Missing API requirement evidence` | An API that the manifest relies on is gone | Review the named requirement |
| `preload image …` | The engine does not have an image | Pull it by digest. Tags are not accepted |
| `Sandbox image platform does not match its pinned manifest` | The image is for another architecture | Pull the linux/amd64 image |
| `fixture build: …` | `build.mjs` failed | Run it by hand: `node tools/sandbox/compat/build.mjs` |

## Upgrade a package

1. Change the version in `package.json` and refresh the lockfile.
2. Run `inventory`. Each mismatch names a pin to review in `manifest.json`.
3. Pin the image of the same Sandbox version, with its manifest in
   `fixtures/image-manifest.json`.
4. Run the native tests, then `sandbox_image`.

The files in `fixtures/celld` come from [celld](https://github.com/denoland/celld)
under the Apache-2.0 [license](fixtures/celld/LICENSE) beside them. Do not edit or
reformat them.

## What it does not cover

A full run is still not complete SDK conformance. Hibernating WebSockets, hosted
Cloudflare and other CPU architectures are outside this harness. The
[package README](../../../packages/cellule-cloudflare/README.md) lists what the facade
supports.
