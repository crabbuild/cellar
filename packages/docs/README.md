<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Cellule documentation website

The Cellule website uses Next.js, Fumadocs Core and UI, React and TypeScript.
It exports a static site for Cloudflare Workers Static Assets at `cellule.dev`.
The [developer introduction](content/index.md) leads into the guides,
examples and interactive diagrams.

## Review locally

Use a Git checkout, Node.js 24, npm and Python 3. Run from the repository root.

```sh
cd packages/docs
npm ci
npm run build
npm run preview
```

Open [the homepage](http://127.0.0.1:8787/) or pick a
[developer quickstart](http://127.0.0.1:8787/docs/). Try the
[Multi-Raft simulator](http://127.0.0.1:8787/docs/architecture/multi-raft/)
and the [durability comparison](http://127.0.0.1:8787/docs/durability/).
All simulations run in the browser. They require no live Cellule cluster,
object store or Cloudflare account. Use `npm run dev` for component work on
port 3000. Restart it after changes to imported guides or the content inventory.

## Maintain the site

- Edit guides, examples, crate docs and engineering records in their owning
  directories. Follow the [maintenance guide](../../docs/25-documentation-maintenance.md)
  to regenerate the catalog. The site reads the checked-out files and pins
  repository links to Git HEAD. Uncommitted changes only appear locally.
- [inventory.ts](scripts/inventory.ts) uses the numbered guide routes and
  example collections below. Keep the tables in sync with the catalog.
  New tracked guides and example READMEs need destinations.
- [content](content/) holds web introductions in Markdown. Add example
  walkthroughs and collection tours to [paths.ts](content/paths.ts).
  Each primitive needs a [contract](content/primitives.ts), an
  [SDK declaration](scripts/signatures.ts) and a [local exercise](content/exercises.ts).
  Include prerequisites, commands, a checkable result and a failure case.
- The [quickstarts](scripts/quickstarts.ts) use shell commands from the
  counter, multi-tenant account, queue and streaming guides. Check all three
  steps and their expected results when an example changes.
- Pick complete source ranges in [excerpts.ts](content/excerpts.ts) and assign
  examples by route in [code.ts](scripts/code.ts). Use a unique opening marker
  and the first matching closing marker. Preparation reads the actual file
  and links to its revision and lines. Review the snippet in context when
  markers change.
- Run `npm run update:ci-paths` in `packages/docs` after changing the files
  imported by excerpts, SDK declarations or diagrams. Commit the updated
  [website workflow](../../.github/workflows/docs-website.yml) so those files
  trigger CI. The unit tests check the path list.
- [prepare.ts](scripts/prepare.ts) imports GitHub-flavored Markdown, resolves
  links, renders code and diagrams, and generates article data and search
  indexes. Fumadocs resolves routes and provides the theme.
- Put the task in the opening paragraph of a local guide, the action in a
  primitive definition or [the route introduction](content/introductions.ts)
  for an imported page. The directory and search use the same copy. Search loads
  titles and symbols on demand, then full text for the chosen section.
- Register concept simulations in [visuals.tsx](components/visuals.tsx) or add
  an accessible, zoomable SVG in [diagrams.ts](content/diagrams.ts).
- Describe component groups and directed connections in
  [systems.ts](content/systems.ts). The SVG and the text alternative share
  ordered steps. Put decisions and conditions in the step text.
- Show the diagram first at every screen size and offer **Read as text**.
  Use the compact layout when available. Allow horizontal scrolling to keep
  labels at least 12 pixels tall.
- Use [the explorer](components/explorer.tsx) and
  [the offline flow definitions](../../tools/docs/build.py) for lifecycle
  diagrams with failure branches. Keep failure assumptions visible.

### Keep guides easy to scan

Lead with a task and an example. Reserve Mermaid for sequences.

- For local guides, put a key from [inline-flows.ts](content/inline-flows.ts)
  or [systems.ts](content/systems.ts) in a `diagram` fence.
- Match imported flows in source order in [article-flows.ts](content/article-flows.ts).
  Preparation checks the source labels.

[Reading layout](scripts/reading.ts) runs after indexing. It splits long
paragraphs at sentence boundaries, groups extra detail, and adds filters to
long SDK and source inventories.

Give each task a second-level heading and keep essential caveats beside the
relevant step. The [page template](app/docs/[[...slug]]/page.tsx) renders the
diagrams, guide and source examples in reading order. Derive both
[outlines](components/outline.tsx) from that order. Keep each target in the
static document so readers can follow links without JavaScript.

- Open projects with setup, primitives with an SDK exercise, comparisons
  with a table and architecture guides with a diagram.
- Give second-level headings descriptive names. Reference search and
  operational checklists use these headings.

The homepage and docs share [three stages](lib/model.ts).
[Collection paths](content/paths.ts) link guides to examples.
[Practice questions](content/checkpoints.ts) suggest experiments.
[Reference and example diagrams](content/reading-flows.ts) share the
architecture guides’ SVG viewer.

The order, placement and limit diagrams have [dedicated layouts](scripts/feature-flows.ts).
Keep labels and connections in the flow definitions. The generator checks the
endpoints and renders both screen sizes with the same step order.

### Simulations

The [counter](components/counter.tsx) keeps two named counters in memory until reload.
Compare a failed proof with a lost reply in the
[write diagram](http://127.0.0.1:8787/docs/architecture/).
Run the local quickstart to exercise the real handler.

The [routing demo](components/request-maps.tsx) follows the
[bindings manifest](../../examples/bindings/project-rust.json).
Picking a binding or destination updates the same route as the keyboard controls.

The [homepage walkthrough](content/home.ts) runs simulations in the browser.
It sends no requests to a live fleet.

- The [cart simulation](components/cart-demo.tsx) follows Maya’s cart (42)
  and Leo’s (43). The handlers and restart commands use the
  [bindings project](../../examples/bindings/README.md#shopping-cart) in four languages.
- [Alarms and WebSockets](components/home-work.tsx) follow the
  [alarm handler](../../examples/alarm/main.rs) and
  [streaming client](../../examples/streaming/check.mjs).
- [Placement and failover](components/fleet-map.tsx) share a selected cell
  and three-voter groups. Each switch models a new command after election
  and catch-up with valid authority. Quorum replies require publication.
- The [lost reply demo](components/cell-scene.tsx) illustrates the
  [account handler’s receipt pattern](../../examples/multi-tenant/README.md).
  Its local development command runs on one host.
- The [recovery examples](components/use-cases.tsx) separate application
  responsibilities from runtime guarantees.

## Check the exported site

After building, run these checks in `packages/docs`. Keep the preview running
for the full mobile sweep. Playwright can start its own preview for `test:ui`.

```sh
npm run typecheck
npm run lint
npm test
npm run check:export
npx playwright install chromium firefox webkit
npm run test:ui
npm run check:browser
```

Export checks cover routes, visuals, IDs, search and fragment destinations,
local assets, metadata and size limits.

The browser sweep compares the outline to the order of sections on each page
and checks that every target is visible. Allow up to three 360 × 800 phone
screens for the first docs example, diagram or directory. Each homepage
section has the same limit, with one screen for the introduction.

The sweep checks horizontal overflow, runs axe on each expanded section,
tries the second step of each explorer, decodes all illustrations and
switches every diagram between its visual and text views.

The cross-browser suite covers the labs, search, keyboard access, copy buttons,
theme, redirects and representative automated accessibility scans. Use the
[project harnesses](../../docs/19-testing-qualification.md) to qualify real
Cellule deployments.

## Release to Cloudflare

The [Wrangler configuration](wrangler.jsonc) serves only `out/`. Preview
uses a local server. The production environment attaches the apex
`cellule.dev`. Verify the hostname is available in the intended Cloudflare
zone before the first release. If the hostname changes, set `SITE_ORIGIN` to
the new HTTPS origin without a trailing slash for both build and export checks,
and update the production route.

Validate packaging locally.

```sh
npx wrangler deploy --dry-run --env production
```

The [website workflow](../../.github/workflows/docs-website.yml) archives the
tested `out/` and `wrangler.jsonc` for seven days. Pull requests use a test
merge revision. For release, run the workflow on the reviewed revision and
match the archive name and source links to that commit.

For an authorized release, use a reviewed, clean build from the
intended commit and run `npx wrangler deploy --env production` with the
appropriate Cloudflare account. Keep credentials outside the tree. Record
the commit and version, verify the homepage, nested URLs, sitemap, search and
404 over HTTPS, and restore the previous reviewed deployment if checks fail.

## Reading paths

| Reader | First task | What comes next |
| --- | --- | --- |
| New developer | Run the counter, change one cell, restart, read both cells | Model an account, choose a primitive, handle a lost reply |
| Application developer | Find a binding by name, task or SDK symbol | Compare its scope and limits, open a runnable example and inspect the implementation |
| Platform engineer | Trace a request to its owner | Choose an HTTP host and durability mode, configure policy, package an executable |
| Operator | Deploy and observe a node | Diagnose admission or proof failures, drain, recover and check readiness |
| Reviewer or contributor | Look up a design by subsystem | Compare contract, implementation status, decision record and release criteria |

## Canonical routes

The homepage is `/`. Use the following paths **under `/docs/`** with a final
slash. Each guide has one canonical destination, even when several paths lead
to it. Section landings answer a question and link to specific pages.

| Path | Primary source | Reader outcome |
| --- | --- | --- |
| index | [Library](../../docs/README.md) | Choose a path by task or role |
| start/overview | [01](../../docs/01-overview.md) | Decide if a cell fits |
| start/quickstart | [02](../../docs/02-quickstart.md) | Run the counter and verify persistence |
| architecture/overview | [03](../../docs/03-architecture.md) | Follow decisions, effects, events and writes |
| concepts/cellularization | [Cellularization](content/concepts/cellularization.md) | Partition a workload and compare Multi-Raft group layouts |
| concepts/modeling | [04](../../docs/04-cell-modeling.md) | Choose boundaries, names and partitions |
| concepts/lifetimes | [05](../../docs/05-sdk-and-lifetimes.md) | Scope authority, concurrency and handles |
| build/transactions | [06](../../docs/06-storage-transactions.md) | Choose an atomic update and a migration strategy |
| build/calls | [07](../../docs/07-routing-rpc.md) | Route, call and reconcile ambiguous mutations |
| build/background-work | [08](../../docs/08-asynchronous-work.md) | Choose alarms, jobs, workflows or cron |
| build/integrations | [09](../../docs/09-integrations.md) | Connect storage, networks and process providers |
| deploy/embedding | [10](../../docs/10-embedding.md) | Own the node lifecycle and executors |
| reference/configuration | [11](../../docs/11-configuration.md) | Compare library policy, CLI defaults and limits |
| deploy/packaging | [12](../../docs/12-packaging-deployment.md) | Build, verify, publish, install, roll out and roll back |
| deploy/topology | [13](../../docs/13-fleet-topology.md) | Plan store, peers and failure domains |
| deploy/security | [14](../../docs/14-security-tenancy.md) | Define identity, trust and tenant boundaries |
| operate/observability | [15](../../docs/15-observability.md) | Distinguish health, admission, proof and outcome signals |
| operate/capacity | [16](../../docs/16-capacity-scaling.md) | Size and test a workload, including hot cells |
| operate/runbooks | [17](../../docs/17-operations.md) | Start, drain, fence and respond to incidents |
| operate/recovery | [18](../../docs/18-recovery-backup.md) | Restore predecessor history and verify admission |
| operate/testing | [19](../../docs/19-testing-qualification.md) | Choose harnesses and failure drills |
| contribute/delivery | [20](../../docs/20-team-delivery.md) | Review contracts and assign ownership |
| operate/readiness | [21](../../docs/21-production-readiness.md) | Evaluate release evidence and remaining gates |
| reference/sdk | [22](../../docs/22-api-reference.md) | Resolve a public symbol to its contract and source |
| reference/cli | [23](../../docs/23-cli-reference.md) | Check command syntax and operator boundaries |
| reference/glossary | [24](../../docs/24-glossary.md) | Resolve terminology and aliases |
| contribute/documentation | [25](../../docs/25-documentation-maintenance.md) | Update guides, diagrams and source links |
| build/event-delivery | [26](../../docs/26-event-delivery.md) | Publish, consume, deduplicate, prove and acknowledge |
| build/streaming | [27](../../docs/27-streaming-and-websockets.md) | Stream bytes, upgrade, forward and handle backpressure |
| design/decisions/… | [ADRs](../../docs/adr/README.md) | Read decisions at their original revision |
| contribute/templates/… | [Templates](../../docs/templates/) | Start a brief, contract, release checklist or incident record |
| design/… | [Technical library](../../docs/design/README.md) | Explore implemented, experimental and proposed designs |
| examples/… | [Example library](../../examples/README.md) | Filter recipes and labs by goal, runtime and requirements |

## Guide coverage

Use short, focused pages to connect the existing guides. Give each a specific
decision, a worked example and a link to the deeper contract.

- **Start** — From a checkout to a running service, prerequisites by platform,
  expected output, common setup failures and a first safe change.
- **Concepts** — Cell, namespace, identity, node and fleet. Compare local state,
  shared bindings, event lifetimes and durable work. Explain why one hot cell
  cannot be split by adding nodes.
- **Architecture** — Actor and pure decision loop, execution domains, ownership
  and epochs, SQLite/WAL/LTX, output gates, replication and recovery. Draw
  separate paths for Fleet and [Raft commands and queries](../../docs/design/multi-raft/README.md).
  Explain Quorum, S3, read consistency, checkpoints and interrupted commands.
- **Deploy and operate** — Choose local development, embedded host, single
  bucket-backed node or fleet. Include a worked deployment from package to
  verified read, rollback prerequisites and a recovery exercise. Route common
  symptoms to specific runbooks and diagnostics.
- **Design** — Topic introductions for component layout, HTTP, console,
  events, filesystem, RPC, adapters, providers, agents, consensus, cell groups
  and fleet operations. Show the implementation status and link to the owning code.

## Primitive reference

The searchable index at `/docs/primitives/` groups related APIs by task.
Cross-check new capabilities against the public modules in the
[application facade](../../crates/cellule/application/mod.rs), re-exports in the
[SDK](../../crates/cellule/sdk.rs) and the [API map](../../docs/22-api-reference.md)
when updating the index. The examples illustrate specific paths. Support still requires
verification for each runtime and deployment mode.

| Family | Required topics | Starting example |
| --- | --- | --- |
| Handlers and identity | Application, Cell, Registry, Context, Invocation, Output, namespaces, IDs, stubs, class bindings, variables and admission | [Bindings](../../examples/bindings/README.md) |
| Storage | Storage, JSON, structured clones, listing, cursors, transactions, rollback, SQL, sync, migrations, limits | [Counter](../../examples/native-counter/README.md) |
| Cell-local resources | Opt-in cell KV and SQL, event log, files, directories, transactional file operations, checkpoints and cell workflows | [Repository](../../examples/repository/README.md), [filesystem](../../examples/filesystem/README.md) |
| Bound data services | KV metadata and expiry, SQL statements, sessions, batches, read-only operations, Blob objects, ranges, conditions and multipart | [KV](../../examples/kv/README.md), [SQL](../../examples/sql/README.md), [Blob](../../examples/blob/README.md) |
| Communication | Fetch, service bindings, signals, structured and typed RPC, codecs, registration, code generation, outcomes and retry rules | [RPC](../../examples/rpc/README.md), [tooling](../../tools/rpc/README.md) |
| Background work | Event lifetime, wait_until, alarms, wakeups, cell queues, shared queues, delivery settlement, dead letters, cron | [Alarms](../../examples/alarm/README.md), [queues](../../examples/queues/README.md) |
| Workflow service | Replay, steps, sleep, events, batches, retries, compensation, byte outputs, history, retention and schedules | [Workflow](../../examples/workflow/README.md) |
| Event delivery | Transactional outbox, durable streams, cursors, subscriptions, leases, receipts, inbox, deduplication and typed failures | [Durable streams](../../examples/durable-streams/README.md) |
| Web and network | HTTP, bodies, URL, abort events, timers, byte streams, SSE, WebSocket pairs, hibernation, TCP/TLS, outbound policy | [Streaming](../../examples/streaming/README.md) |
| Serving content | Static assets, routing and fallback, caches, HTML rewriting | [Assets](../../examples/static-assets/README.md) |
| Execution | Compiled worker loader, entrypoints, facets, containers, ports, files, exec, sandbox profiles, provider journal and egress | [Facets](../../examples/facets/README.md), [container](../../examples/container/README.md) |
| Owned values | Cell IDs, call ordering, event context, clone, RPC, encoding, JSON, compression, crypto, SQL, streams and web values | [Web APIs](../../examples/webapi/README.md) |
| Consensus | Raft classes and handles, command and query contexts, version observations, receipts, effects and durability selection | [Raft counter](../../examples/raft-counter/README.md), [effects](../../examples/raft-effects/README.md) |

Use the SDK and crate guides in `/docs/reference/` for Node, Host, deployment graph,
policies, execution services, clocks, asset cache, bucket, logs, replicas,
metrics, supervision, shutdown and fleet management. Document extensions
such as [vector search](../../examples/vectordb/README.md) as recipes with
their actual dependencies.

## Languages, integrations and crate guides

The **Languages** landing compares runtime and packaging boundaries.
These sources provide the adapter and integration details.

| Destination | Source material |
| --- | --- |
| Rust and Axum | [cellule](../../crates/cellule/README.md), [Axum and OpenAPI](../../crates/cellule-axum/README.md) |
| Python and FastAPI | [CPython adapter](../../crates/cellule-python/README.md), [FastAPI](../../examples/python-fastapi/README.md) |
| JavaScript and TypeScript | [V8 and Node.js backends](../../crates/cellule-javascript/README.md), [SDK and filesystem tools](../cellule-sdk/README.md), [shared guest operations](../../crates/cellule-guest/README.md) |
| Optional compatibility | [Experimental Workers facade](../cellule-cloudflare/README.md), [R2 subset](../cellule-cloudflare/r2.md), [previews](../cellule-cloudflare/previews.md) |
| Containers and providers | [Container contracts](../../crates/cellule-container/README.md), [outbound transport](../../crates/cellule-egress/README.md) |
| Management | [Admin API](../../crates/cellule-admin/README.md), [console](../console/README.md), [FleetCare](../../examples/fleetcare/README.md) |
| Internals | [Decision core](../../crates/cellule-logic/README.md), [owned values](../../crates/cellule-native/README.md), [capture and restore](../../crates/cellule-ltx/README.md) |

## Example inventory

Use each directory name under `examples/` as its stable slug. Cross-link
from other topics using tags. Keep support code, roadmaps, qualification fixtures
and services with external costs clearly identified.

| Collection | Example slugs |
| --- | --- |
| First applications and routing | `hello`, `counter`, `native-counter`, `router`, `bindings`, `axum-counter`, `multi-tenant`, `team-services`, `rpc` |
| State and files | `sql`, `kv`, `blob`, `vectordb`, `filesystem`, `repository` |
| HTTP and connections | `webapi`, `body`, `static-assets`, `streaming`, `native-websocket`, `wsecho`, `wsclient` |
| Work and delivery | `async`, `alarm`, `queues`, `cron`, `workflow`, `transactional-outbox`, `durable-streams` |
| Languages | `python`, `python-fastapi`, `javascript`, `node` |
| Agents | `durable-agent`, `filesystem-agent`, `pi-agent`, `python-agent`, `vercel-agent` |
| Execution and providers | `facets`, `container`, `native-container`, `native-unkernel`, `sandbox`, `cloudflare-counter`, `cloudflare-sandbox-gateway`, `modal-sandbox-gateway` |
| Hosting and qualification | `embedded-node`, `distributed-fleet`, `ec2-counter`, `fleetcare`, `raft-counter`, `raft-effects`, `primitive-coverage`, `primitive-guest-storage` |
