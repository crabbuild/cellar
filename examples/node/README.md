<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# TypeScript cells on Node.js

Use npm packages, native addons and Node APIs in a Cellule application.

[TypeScript SDK](../../packages/cellule-sdk/README.md) · [Host setup](../../crates/cellule-javascript/README.md) · [Embedded V8 version](../javascript/README.md)

```mermaid
flowchart LR
    client["Client"] --> host["Rust host: cells, storage, durability"]
    host <-->|"Authenticated local connection"| node["Node.js: app.ts and node_modules"]
```

The Rust host starts Node as a child process and stops it on exit. Your handlers keep
their npm packages, and their state stays in Cellule.

## Run it

You need Node 24 or later, on macOS or Linux:

```sh
npm ci --prefix tools/javascript --ignore-scripts
npm ci --prefix examples/node --ignore-scripts
npm run --prefix examples/node build
node tools/javascript/node-package.mjs --runtime examples/node/runtime.json .cellule/node-runtime
cargo run --locked -p cellule --bin cellule -- dev examples/node/project.json --no-watch
```

The fourth command copies Node, the compiled modules and `node_modules` into one
directory. The host is compiled with the hash of every file in it.

## Try it

When it prints `ready`, open a second terminal:

```sh
curl -X POST -d 3 http://127.0.0.1:9876/alice
# {"count":3}

curl http://127.0.0.1:9876/alice
# {"count":3}

curl http://127.0.0.1:9876/compatibility
# {"node":"24.11.1","esm":"app.ts","cjs":"celluleNode","nativeAddon":true, ...}
```

`/compatibility` uses a timer, a file, a dynamic import, CommonJS Lodash, a native
Argon2 addon, a Node stream, `fetch` and React server rendering.

Stop the server with Ctrl-C and start it again: `alice` keeps its count. Add `--clean`
to start from zero.

## How it works

- [app.ts](app.ts) imports Node modules and packages as usual. Nothing is bundled.
- [main.rs](main.rs) calls `NodeOptions::packaged()`, which checks the runtime files
  before Node starts. Without a packaged runtime, it reads `CELLULE_NODE_ENTRY` and
  `CELLULE_NODE_EXECUTABLE`.
- [runtime.json](runtime.json) lists what to copy, and `node_environment` in
  [project.json](project.json) says where it is.
- After a change to `app.ts`, build it, delete `.cellule/node-runtime`, and package it
  again. The [bindings example](../bindings/README.md) runs Node straight from the
  source tree, which is quicker while you edit.

## Deploy it

Build on the operating system and CPU that will serve the application, because Node
and native addons are platform specific:

```sh
cellule build examples/node/project.json --output .cellule/node-package
cellule deploy .cellule/node-package --bucket s3://cells/production
```

Then install it on each node. `--node-root` is the runtime directory's absolute path on
the build machine, because the host only accepts the path it was compiled with:

```sh
cellule install .cellule/node-package --bucket s3://cells/production \
  --output /opt/cellule/node-example --node-root "$PWD/.cellule/node-runtime"
```

For a real release, package the runtime into a path that is the same on every machine,
and set it as the `root` in `project.json`. The installer never overwrites a directory
with different content. Keep uploads and caches elsewhere.

## Limits

- Files that you write and requests that you send with Node APIs are outside Cellule's
  transactions. After a lost response, Cellule cannot tell you whether they happened.
- A blocked event loop or a crash stops the whole application. Run the host under a
  supervisor that restarts it.
- Do not detach child processes. The host ends the process group that it started.
