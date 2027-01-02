<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Team services

Call another team's application through a declared binding, while both ship in one
executable.

## Run it

```sh
cargo run -p cellule --bin cellule --locked -- \
  dev examples/team-services/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

```sh
# The public API forwards to the ledger, which owns the counter.
curl -sS -X POST http://127.0.0.1:9876/counters/alpha
# {"count":1}

curl -sS http://127.0.0.1:9876/counters/alpha
# {"count":1}

curl -sS http://127.0.0.1:9876/counters/beta
# {"count":0}
```

## The key code

The API application knows the ledger only by its binding, from [main.rs](main.rs):

```rust
pub fn api() -> Result<Arc<dyn Application>> {
    Ok(Arc::new(Registry::new(|context, event| {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            Ok(Output::Http(
                context.service("LEDGER")?.fetch(&context, request).await?,
            ))
        })
    })))
}
```

## How it works

```text
 client ──► team-api ──── LEDGER ───► team-ledger ── COUNTERS ──► Counter "alpha"
            serves public HTTP        has no public route         durable state
```

- The [project file](project.json) lists `team-api` as `primary` and `team-ledger`
  under `cohosted`. Public HTTP reaches only the primary application.
- Only the ledger binds `COUNTERS`, so the API cannot touch the counters directly.
- The service call stays inside the process. The cell call may travel to the node
  that owns the counter.

[Run the same handlers on separate Fleet nodes](fleet.rs) with the local test host.

```sh
cargo nextest run --locked -p cellule --test native_node --test-threads=1 \
  -E 'test(remote_ledger_survives_provider_replacement)'
```

The API deployment declares `target.binding("LEDGER")` for a
`FleetServiceTarget` with an agreed namespace, name and contract digest.
The host uses `Node::set_fleet_services` to import authorized provider
certificates and export the ledger to authorized callers. Provision distinct
application TLS credentials per process. Keep the ledger's own HTTP ingress
private. The binding grants no storage privileges.

The default Worker entrypoint supports fetch and RPC. The
[HTTP transport](../../crates/cellule/discovery/bindings/body.rs) forwards
request and response streams in chunks up to 64 KiB. Backpressure comes
from the consumer. A missing end marker fails the body. The encoded request
head, response head and Worker RPC frames each have a 1 MiB limit. Shared
cell calls retain their original checkpoint and receipt limits.

- The caller allows five seconds for the response head. The provider limits
  the entire assignment to 60 seconds.
- WebSocket upgrades and custom entrypoints are unsupported.
- Reconcile lost replies by request ID before retrying. Reinstall grants
  after adopting a new deployment.

## Adapt it

| Concern | Change |
| --- | --- |
| Contract | Agree on routes, errors and retry rules. Start from the [service contract](../../docs/templates/service-contract.md). |
| Identity | Cellule does not tell the ledger which client called the API. Pass on the identity that the API checked, and authorize it again in the ledger. |
| Retries | A lost reply does not prove that the ledger did nothing. Pass one command ID through both applications. |
| Release timing | Cohosted applications deploy together. Use separate deployments when teams must release on their own. |

Next: [routing and RPC](../../docs/07-routing-rpc.md) and
[team delivery](../../docs/20-team-delivery.md).
