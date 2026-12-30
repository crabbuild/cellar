<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Cellule documentation

Run the [quickstart](02-quickstart.md) first. Then pick the guide for your task, or
a [design](design/README.md) to learn why a feature works the way it does.

![Cellule architecture](diagrams/architecture.svg)

## Where to start

| You are | Read in this order |
| --- | --- |
| Building an application | [Overview](01-overview.md), [quickstart](02-quickstart.md), [cell modeling](04-cell-modeling.md), [SDK and lifetimes](05-sdk-and-lifetimes.md), [storage](06-storage-transactions.md), [routing and RPC](07-routing-rpc.md) |
| Running a platform | [Architecture](03-architecture.md), [embedding](10-embedding.md), [configuration](11-configuration.md), [packaging](12-packaging-deployment.md), [topology](13-fleet-topology.md), [security](14-security-tenancy.md) |
| On call for a fleet | [Operations](17-operations.md), [observability](15-observability.md), [recovery](18-recovery-backup.md), [capacity](16-capacity-scaling.md) |
| Leading a team | [Team delivery](20-team-delivery.md), [production readiness](21-production-readiness.md), [decisions](adr/README.md) |
| Contributing to Cellule | [CONTRIBUTING.md](../CONTRIBUTING.md), [AGENTS.md](../AGENTS.md), [architecture](03-architecture.md), [testing](19-testing-qualification.md), [documentation standard](25-documentation-maintenance.md) |

## Guides

### Build an application

| Guide | Use it to |
| --- | --- |
| [Overview](01-overview.md) | Decide whether Cellule fits |
| [Quickstart](02-quickstart.md) | Run, restart and package a counter |
| [Cell modeling](04-cell-modeling.md) | Choose identities, boundaries and transactions |
| [SDK and lifetimes](05-sdk-and-lifetimes.md) | Write handlers and background work |
| [Storage and transactions](06-storage-transactions.md) | Pick a storage API and keep changes atomic |
| [Routing and RPC](07-routing-rpc.md) | Call cells and survive lost replies |
| [Asynchronous work](08-asynchronous-work.md) | Use alarms, cron, queues and workflows |
| [Event delivery](26-event-delivery.md) | Publish and consume durable events |
| [Streaming and WebSockets](27-streaming-and-websockets.md) | Stream responses and hold live connections |
| [Integrations](09-integrations.md) | Reach HTTP services, Blob, sockets and containers |

### Run a platform

| Guide | Use it to |
| --- | --- |
| [Architecture](03-architecture.md) | Understand ownership, decisions and durability |
| [Embedding](10-embedding.md) | Host a node in your own process |
| [Configuration](11-configuration.md) | Set policies, flags and environment variables |
| [Packaging and deployment](12-packaging-deployment.md) | Build, publish, roll out and roll back |
| [Fleet topology](13-fleet-topology.md) | Choose nodes, zones and followers |
| [Security and tenancy](14-security-tenancy.md) | Draw trust boundaries and isolate tenants |
| [Observability](15-observability.md) | Collect health, logs, metrics and traces |
| [Capacity and scaling](16-capacity-scaling.md) | Find limits and hot cells |
| [Operations](17-operations.md) | Start, roll, drain and stop nodes |
| [Recovery and backup](18-recovery-backup.md) | Know what a failure can lose, and drill for it |
| [Testing and qualification](19-testing-qualification.md) | Choose the tests for a change or a release |
| [Team delivery](20-team-delivery.md) | Assign owners and change contracts safely |
| [Production readiness](21-production-readiness.md) | Check an application before launch |

### Reference

| Document | Contents |
| --- | --- |
| [API map](22-api-reference.md) | Entry points by task, linked to source |
| [CLI](23-cli-reference.md) | Commands and flags |
| [Glossary](24-glossary.md) | One definition per term |
| [Documentation standard](25-documentation-maintenance.md) | How to write and check these documents |
| [Designs](design/README.md) | The idea, guarantees and limits of each feature |
| [Decision records](adr/README.md) | Choices that constrain later work |
| [Application brief](templates/application-brief.md), [service contract](templates/service-contract.md), [release checklist](templates/release-checklist.md), [incident record](templates/incident-record.md) | Templates to copy |

## Crates

| Crate | Read it to |
| --- | --- |
| [cellule](../crates/cellule/README.md) | Build an application or run a node |
| [cellule-axum](../crates/cellule-axum/README.md) | Use Axum handlers, external ingress or OpenAPI |
| [cellule-python](../crates/cellule-python/README.md) | Write handlers in Python |
| [cellule-javascript](../crates/cellule-javascript/README.md) | Write handlers in JavaScript or TypeScript |
| [cellule-guest](../crates/cellule-guest/README.md) | Change the layer that language adapters share |
| [cellule-container](../crates/cellule-container/README.md) | Add a container or sandbox provider |
| [cellule-egress](../crates/cellule-egress/README.md) | Intercept a container's outbound traffic |
| [cellule-admin](../crates/cellule-admin/README.md) | Run or embed the management console |
| [cellule-logic](../crates/cellule-logic/README.md) | Change the pure decision core |
| [cellule-native](../crates/cellule-native/README.md) | Change shared values, codecs and web primitives |
| [cellule-ltx](../crates/cellule-ltx/README.md) | Change SQLite capture, replication or restore |

Runnable code lives in the [example catalog](../examples/README.md).

## Diagrams

Open [index.html](index.html) from a checkout to search these documents and step
through the interactive flows. It needs no build or network. Each flow also works on
its own when you open its SVG in a browser.

| Interactive flow | Shows |
| --- | --- |
| [Request routing](diagrams/routing-flow.svg) | From a cell's name to its owner and back |
| [Write durability](diagrams/write-flow.svg) | From a command to a proven reply |
| [Recovery](diagrams/recovery-flow.svg) | How a node starts after a crash |
| [Deployment](diagrams/deployment-flow.svg) | From source code to running nodes |
| [Event delivery](diagrams/async-flow.svg) | From a transaction to an acknowledged batch |
| [Shutdown](diagrams/shutdown-flow.svg) | What a graceful stop waits for |

| Question | Diagram |
| --- | --- |
| Which changes are atomic together? | [Transaction boundaries](diagrams/transaction-boundaries.svg), [cell boundaries](diagrams/cell-boundaries.svg) |
| What happens when a reply is lost? | [Command retries](diagrams/command-retries.svg) |
| Can work continue after a response? | [SDK lifetimes](diagrams/sdk-lifetimes.svg) |
| How do decisions become I/O? | [Decision loop](diagrams/decision-loop.svg) |
| Which crate owns a change? | [Workspace crates](diagrams/workspace-crates.svg), [native primitives](diagrams/native-primitives.svg) |
| Who serves public HTTP? | [Hosting modes](diagrams/hosting-modes.svg) |
| How do language handlers keep authority? | [Language invocations](diagrams/language-invocations.svg), [typed RPC](diagrams/typed-rpc-contract.svg) |
| How does SQLite state reach a replica? | [LTX replication](diagrams/ltx-replication.svg) |
| Which file and business updates commit together? | [Filesystem contract](diagrams/filesystem-contract.svg) |
| When can a consumer acknowledge? | [Event delivery](diagrams/event-delivery.svg) |
| How do nodes share a fleet? | [Fleet topology](diagrams/fleet-topology.svg), [fleet lifecycle](diagrams/fleet-lifecycle.svg) |
| How do quorum and archive proofs differ? | [Consensus contract](diagrams/consensus-contract.svg) |
| How does the console reach a cell? | [Management requests](diagrams/management-requests.svg) |
| How does a release move through a team? | [Team delivery](diagrams/team-delivery.svg) |
