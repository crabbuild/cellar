<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Native counter

A complete application in one file: a cell, its routes, its assets and its own
`main`. Copy it to start your own package.

## Run it

```sh
cargo run -p cellule --bin cellule --locked -- \
  dev examples/native-counter/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

```sh
curl -sS -X POST http://127.0.0.1:9876/counters/alpha
# {"count":1}

# Another name is another cell.
curl -sS http://127.0.0.1:9876/counters/beta
# {"count":0}

# The page is a packaged asset.
curl -sS http://127.0.0.1:9876/ | grep '<h1>'
# <h1>Native Cellule counter</h1>
```

Stop the server with Ctrl-C, start it again, and read `alpha`: the count is still
there.

## The key code

`main` registers each code version and runs the host, from [main.rs](main.rs):

```rust
fn main() -> Result<()> {
    NativeDaemon::local(graph())
        .register(SCRIPT, "v1", || application("v1"))?
        .register(SCRIPT, "v2", || application("v2"))?
        .run()
}
```

`NativeDaemon` is this file's name for `cellule::sdk::Host`.

## How it works

```text
 main.rs
 ├── Counter          the cell: reads and writes its own count
 ├── application()    the routes: /counters/NAME and /assets-binding/
 ├── graph()          classes and bindings, for a start without a package
 └── main()           registers the versions and runs the process
 project.json         classes, bindings and assets, for dev, build and deploy
```

The [project file](project.json) picks the version to run. With both versions in one
executable, a node can finish old requests while new ones use the new code.

## Adapt it

| Concern | Change |
| --- | --- |
| Your own package | Rename the script, the class and the binding, in `main.rs` and in the project file. |
| Retries | A POST has no command ID, so retrying a lost reply can count twice. [Save a receipt](../../docs/06-storage-transactions.md#make-a-command-safe-to-retry) with the change. |
| Access | Anyone who knows a name can change its count. See [multi-tenant accounts](../multi-tenant/README.md). |
| Release | Set `"profile": "release"`, then run `cellule build` with `--output counter-package`. |

Next: the [quickstart](../../docs/02-quickstart.md), then
[packaging and deployment](../../docs/12-packaging-deployment.md).
