<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Examples

Runnable applications that each teach one part of Cellule. Begin with the
[counter](counter/README.md), then pick a topic below.

## Run an example

You need [rustup](https://rustup.rs), native C/C++ build tools and curl. The checkout
pins its own Rust toolchain. From the repository root, name a project file:

```sh
cargo run -p cellule --bin cellule --locked -- \
  dev examples/counter/project.json
```

The first build compiles Cellule itself, so it takes a while. When the command prints
`ready`, call the example from a second terminal:

```sh
curl -sS -X POST http://127.0.0.1:9876/counters/alpha
# {"count":1}
```

| Option | Effect |
| --- | --- |
| `--port PORT` | Listens on another port, so that two examples can run together |
| `--logs` | Shows the node's logs |
| `--no-watch` | Stops `dev` from rebuilding when you edit the source |
| `--clean` | Deletes this example's local state, then starts |

Press Ctrl-C to stop. State lives in `.cellule/` beside the project file, so it survives
a restart. Local variables go in a `.dev.vars` file in the same place. Git ignores both.
The [CLI reference](../docs/23-cli-reference.md#develop-and-supervise) has every option.

An example needs nothing more, unless its table says so. Some start with a different
command, which their README gives. Most accept every caller, to stay short, so read
[security and tenancy](../docs/14-security-tenancy.md) before you expose one.

## Start here

| Example | Shows |
| --- | --- |
| [hello](hello/README.md) | One function that answers an HTTP request |
| [counter](counter/README.md) | A durable count for each name, changed in a transaction |
| [native-counter](native-counter/README.md) | A complete application with its own `main`, ready to copy |

## Storage

| Example | Shows |
| --- | --- |
| [sql](sql/README.md) | A SQL database that many handlers share |
| [kv](kv/README.md) | Shared keys with expiry and paged listing |
| [blob](blob/README.md) | Objects in a bucket, streamed to the client |
| [filesystem](filesystem/README.md) | Files inside a cell that commit with its other data |
| [vectordb](vectordb/README.md) | Nearest-vector search in a cell's database |

## Asynchronous work

| Example | Shows |
| --- | --- |
| [alarm](alarm/README.md) | Waking a cell at a chosen time |
| [async](async/README.md) | Finishing a short task after the response |
| [cron](cron/README.md) | Running a handler on a calendar |
| [queues](queues/README.md) | Retries, duplicate jobs and a dead-letter queue |
| [workflow](workflow/README.md) | Named steps that keep their results after a crash |
| [transactional-outbox](transactional-outbox/README.md) | An order saved with the promise to publish it |
| [durable-streams](durable-streams/README.md) | Events committed with an order and counted once. Experimental |

## Realtime

| Example | Shows | Also needs |
| --- | --- | --- |
| [wsecho](wsecho/README.md) | Connections that stay open while the cell is out of memory | |
| [wsclient](wsclient/README.md) | Opening a WebSocket from a handler | |
| [native-websocket](native-websocket/README.md) | Sockets that a handler owns, and sockets that a cell owns | A variable that its README sets |
| [streaming](streaming/README.md) | WebSockets and server-sent events in four languages | Node 24+ or CPython 3.14, except for Rust |

## HTTP

| Example | Shows |
| --- | --- |
| [webapi](webapi/README.md) | URLs, headers and an ordinary Rust crate |
| [body](body/README.md) | Collecting a body under a limit, or streaming it |
| [static-assets](static-assets/README.md) | Packaged files, and which requests your code sees first |
| [axum-counter](axum-counter/README.md) | Axum handlers and OpenAPI, on Cellule's HTTP server or your own |

## Composition

| Example | Shows | Also needs |
| --- | --- | --- |
| [router](router/README.md) | Finding a cell from a URL | |
| [rpc](rpc/README.md) | Calling a method on a cell | |
| [bindings](bindings/README.md) | Binding names, classes and cell names in four languages | Node 24+ or CPython 3.14, except for Rust |
| [facets](facets/README.md) | A private child cell with its own code and database | |
| [team-services](team-services/README.md) | Two applications in one executable, joined by a service binding | |
| [multi-tenant](multi-tenant/README.md) | Checked identity, separate tenants and commands that are safe to retry | |
| [embedded-node](embedded-node/README.md) | A node inside your own process | |
| [native-unkernel](native-unkernel/README.md) | Run Linux commands in Wasmtime and store the results in cell SQLite | Pinned kernel image |

## Languages

| Example | Shows | Also needs |
| --- | --- | --- |
| [python](python/README.md) | Python handlers for HTTP, storage, queues and cron | CPython 3.14 |
| [python-fastapi](python-fastapi/README.md) | A FastAPI service whose state lives in cells | `uv` and Python 3.11+ |
| [javascript](javascript/README.md) | TypeScript cells inside the executable, on V8 | Node 24+ to build |
| [node](node/README.md) | npm packages, native addons and Node APIs | Node 24+ |

## Containers and sandboxes

| Example | Shows | Also needs |
| --- | --- | --- |
| [container](container/README.md) | One container for each cell, called over HTTP | Docker or Podman |
| [sandbox](sandbox/README.md) | Running a fixed tool in a container | Docker or Podman |
| [native-container](native-container/README.md) | The project that both of those run | Docker or Podman |
| [cloudflare-sandbox-gateway](cloudflare-sandbox-gateway/README.md) | Sandboxes on Cloudflare Containers | Docker and Node. A Cloudflare account to deploy |
| [modal-sandbox-gateway](modal-sandbox-gateway/README.md) | Sandboxes on Modal | Python 3. A Modal account to deploy |

## Agents

| Example | Shows | Also needs |
| --- | --- | --- |
| [durable-agent](durable-agent/README.md) | Saved steps that continue after a crash, without a model | |
| [python-agent](python-agent/README.md) | PydanticAI with durable history and tool receipts | CPython 3.14. An OpenAI key is optional |
| [pi-agent](pi-agent/README.md) | A Pi agent that resumes after a crash without repeating saved work | Node 24+. An OpenAI key is optional |
| [vercel-agent](vercel-agent/README.md) | A browser chat on the Vercel AI SDK that survives a crash | Node 24+. An OpenAI key is optional |
| [filesystem-agent](filesystem-agent/README.md) | An agent that keeps files for each session | Node 24+ |

## Fleets

| Example | Shows | Also needs |
| --- | --- | --- |
| [raft-counter](raft-counter/README.md) | Quorum writes and reads on three local nodes | OpenSSL and jq |
| [raft-effects](raft-effects/README.md) | An event between replicated cells, applied once even if a leader stops | Python 3.11+ |
| [distributed-fleet](distributed-fleet/README.md) | Recovery and capacity of a three-node fleet | Docker, Colima and Python 3 |
| [ec2-counter](ec2-counter/README.md) | Replicated counters on a fleet that grows and shrinks | AWS instances and a bucket that you pay for |
| [cloudflare-counter](cloudflare-counter/README.md) | A counter on a Cloudflare Container, durable in R2 | Docker and a Cloudflare account to deploy |
| [primitive-coverage](primitive-coverage/README.md) | The application that the Raft primitive tests deploy | The `rustfs` server and jq. Docker to qualify |
| [primitive-guest-storage](primitive-guest-storage/README.md) | Python and JavaScript storage on a quorum, run by tests | Node 24+ or CPython 3.14 |

## Full applications

| Example | Shows | Also needs |
| --- | --- | --- |
| [repository](repository/README.md) | Issues, pull requests and boards, with one cell for each repository | |
| [fleetcare](fleetcare/README.md) | A field-service application on three nodes, with the console and a load suite | Docker, Colima and Python 3 |

## Find your way around

The small Rust examples share one executable, so most of them have no `main`:

```text
 examples/
 ├── main.rs             shared host: registers the examples and routes to them
 ├── NAME/main.rs        the code of one example
 ├── NAME/project.json   its cells, bindings and assets
 ├── project.json        most of these examples on one node
 └── catalog.json        a route to try for each of them
```

To test one, this script sends its requests, restarts it and checks its state:

```sh
cargo build -p cellule --bin cellule --locked
python3 examples/focused_smoke.py --cellule target/debug/cellule --example counter
```
