# Native Rust

Define a handler, register its factory and package both in a native executable.

## Register an application

Import types from `cellule::sdk`. Register a factory for each class. The gateway resolves the name and forwards the request.

See [the registration](https://cellule.dev/docs/languages/rust/#example-code-2) and [the handler](https://cellule.dev/docs/languages/rust/#example-code-1).

## Pick the HTTP owner

| Host | Use it when |
| --- | --- |
| [Native counter](../../../../examples/native-counter/README.md) | Cellule runs the process |
| [Axum](../../../../examples/axum-counter/README.md) | Your router owns middleware and OpenAPI |
| [Embedded node](../../../../examples/embedded-node/README.md) | You own listeners, executors and supervision |

## Exercise the boundary

Verify independent names, restart the native application and read the original state. Add a command receipt before enabling retries of a mutation. The [multi-tenant recipe](../../../../examples/multi-tenant/README.md) demonstrates atomic receipts and input conflicts.

[Crate guide](../../../../crates/cellule/README.md) · [SDK map](../../../../docs/22-api-reference.md) · [Packaging](../../../../docs/12-packaging-deployment.md)

## Trace a request through the native host

Use the [code examples](https://cellule.dev/docs/languages/rust/#example-code) to follow a request from the project to SQLite. The project selects `v1`. The executable registers both versions, so selecting one of them does not require discovering a plugin at runtime.

The entrypoint resolves a name through `COUNTERS` and forwards the request to the selected cell. The handler reads `count` from that cell. Only POST increments it.

From the repository root with the pinned Rust toolchain and native build tools, start the host. Leave it running until the CLI prints `ready`.

```sh
cargo run --locked -p cellule --bin cellule -- \
  dev examples/native-counter/project.json --no-watch
```

In another terminal, pick an unused name and send one mutation. Keep this shell open for the restart check.

```sh
origin=http://127.0.0.1:9876
name="trial-$(date +%s)"
curl -fsSi -X POST "$origin/counters/$name"
curl -fsSi "$origin/counters/$name"
curl -fsS "$origin/counters/$name-other"
```

The first two responses have status 200 and body `{"count":1}`. The third has `{"count":0}`. Inspect `x-native-version` for the application selection and `x-native-instance` for the runtime that served the request.

### Check what survived

Stop the host with Ctrl-C, restart with the same command and repeat only the reads. The runtime instance can change. The counts should remain 1 and 0. If both read 0, verify the exact name, project and `examples/native-counter/.cellule` directory. The development flag `--clean` resets state.

A second POST is a second increment. If a client loses the first response it cannot safely infer that a retry is free. For payments or quotas, use the [receipt transaction](../../../../examples/multi-tenant/README.md) pattern to persist the result in the same operation as the balance change.
