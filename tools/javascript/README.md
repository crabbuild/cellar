<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# JavaScript build tools

Check, bundle and package JavaScript and TypeScript applications for a Cellule host.

[Host setup](../../crates/cellule-javascript/README.md) · [V8 example](../../examples/javascript/README.md) · [Node example](../../examples/node/README.md)

```mermaid
flowchart LR
    ts["TypeScript"] --> build["build.mjs"] --> bundle["One bundle"] --> v8["Executable with V8"]
    ts --> emit["node-build.mjs"] --> dist["Modules in dist"]
    dist --> pack["node-package.mjs"] --> dir["Runtime directory for Node"]
```

Install the pinned compiler and bundler once, with Node 24 or later:

```sh
npm ci --prefix tools/javascript --ignore-scripts
```

## Find the right tool

| To | Run | The file's fields |
| --- | --- | --- |
| Build a bundle for embedded V8 | `build.mjs javascript.json` | `entry`, `output`, `tsconfig` |
| Compile TypeScript for Node | `node-build.mjs tsconfig.json` | Any TypeScript options, with an `outDir` inside the project |
| Package Node for `cellule build` | `node-package.mjs --runtime runtime.json DIRECTORY` | `application`, `entry`, `files` |
| Package Node and a host together | `node-package.mjs host.json DIRECTORY` | The same, and `host` |

An application usually calls the first two from its own `build` script. A type error
fails the build and removes the old output, so Cargo cannot embed a stale file.

## Build a V8 bundle

The [V8 example](../../examples/javascript/javascript.json) has this configuration:

```json
{ "entry": "app.ts", "output": "app.bundle.js", "tsconfig": "tsconfig.json" }
```

```sh
npm ci --prefix examples/javascript --ignore-scripts
node tools/javascript/build.mjs examples/javascript/javascript.json
```

The result is `app.bundle.js`, and `app.bundle.js.json` with the hashes of the bundle
and of the `package-lock.json` beside the configuration. Imports of Node modules,
imports that depend on a run-time value, and bundler warnings are errors.

## Package a Node runtime

The packager copies the Node executable that runs it, your modules and their
dependencies:

```sh
npm ci --prefix examples/node --ignore-scripts
npm run --prefix examples/node build
node tools/javascript/node-package.mjs --runtime examples/node/runtime.json .cellule/node-runtime
```

| Rule | Reason |
| --- | --- |
| Run it on the target's operating system and CPU | Node and native addons are platform specific |
| Choose an output path that does not exist, outside the application | The packager never overwrites a package |
| List every file and directory in `files` | Nothing is copied by default |

`node-package.json` in the output records the hash of every file. Without `--runtime`,
the output also has the host and a `launch.sh` that checks those hashes before it
starts.

## Work on the tools

```sh
npm run --prefix tools/javascript format
npm run --prefix tools/javascript format:check
npm test --prefix tools/javascript
```

The formatter covers the JavaScript runtime and its test support, the Cloudflare
package, this directory and `tools/sandbox`. It skips `node_modules`, `dist` and pinned
upstream files.
