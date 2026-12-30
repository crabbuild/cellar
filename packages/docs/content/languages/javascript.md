# JavaScript and TypeScript

Choose embedded V8 or a Node.js process for your handler and see how it calls back into the host.

## Choose a backend

| Runtime | Use it for |
| --- | --- |
| [Embedded V8](../../../../examples/javascript/README.md) | Bundled npm logic |
| [Node.js](../../../../examples/node/README.md) | Native addons, Node built-ins or server rendering |

Build and ship the artifacts for the runtime you selected.

## Keep authority scoped

Resolve business identity through declared bindings. Perform storage and network work with the invoking context. Scope asynchronous work to the owning invocation and use durable checkpoints for work that has to survive a process failure. The [Pi agent](../../../../examples/pi-agent/README.md) illustrates recovery across steps.

## Verify your build

Type-check against the [SDK declarations](../../../cellule-sdk/README.md), follow the matching example's locked install and bundling steps, and test the artifact on the target runtime. For Node, keep the verified runtime directory with the executable.

[Adapter contract](../../../../crates/cellule-javascript/README.md) · [Build tooling](../../../../tools/javascript/README.md) · [Filesystem agent](../../../../examples/filesystem-agent/README.md)

## Build the TypeScript counter

This example validates the request with Zod. The build turns TypeScript and its dependencies into a checked bundle. The Rust host includes that bundle in its executable. Run from the repository root with npm, Node.js and the pinned Rust toolchain.

```sh
npm ci --prefix tools/javascript --ignore-scripts
npm ci --prefix examples/javascript --ignore-scripts
npm run --prefix examples/javascript build
cargo build --locked -p cellule-javascript --features embed \
  --bin cellule-javascript-example
cargo run --locked -p cellule --bin cellule -- \
  build examples/javascript/project.json --output .cellule/javascript-package
```

Check the bundle inventory and package target before [installing the package](../deploy/first-deployment.md). The build stops after producing files. Set `ORIGIN` to the base URL of your running example deployment. Use a fresh pair of names.

```sh
: "${ORIGIN:?Set ORIGIN to the running TypeScript counter URL}"
name="sample-$(date +%s)"
curl -fsS -X POST "$ORIGIN/$name" \
  -H 'content-type: application/json' -d '3'
curl -fsS "$ORIGIN/$name"
curl -fsS "$ORIGIN/$name-other"
```

The payload here is a JSON integer between 1 and 100. Passing `{"amount":3}` fails the handler’s schema. Expect the first two requests to report 3 and the independent name to report 0.

## Review the concurrency boundary

Read the [V8 example](https://cellule.dev/docs/languages/javascript/#example-code-1) from `storage.read` through `storage.sync`. Two requests can each observe 0. Adding 3 and 4 in independent, unconditional writes could leave the total at 4. Supplying the read snapshot under `checks` lets the host reject the stale update.

The [JavaScript counter](https://cellule.dev/docs/languages/javascript/#example-code-0) returns 409 for a failed snapshot check. A lost reply still needs application-level reconciliation. The [routing handler](https://cellule.dev/docs/languages/javascript/#example-code-3) selects the cell by name.

If the compiler reports a missing bundle, rebuild the JavaScript inputs before invoking Cargo. Repeat the bundle and native builds after changing SDK code or dependencies. If your package loads a native Node addon, follow the separate [Node packaging steps](../../../../examples/node/README.md) and verify the runtime directory on the deployment target.
