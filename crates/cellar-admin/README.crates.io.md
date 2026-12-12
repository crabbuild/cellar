<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

<img src="../../packages/console/public/cellar-icon.png" alt="Cellar logo" width="56" height="56" />

# cellar-admin

Inspect and manage a Cellar fleet through an authenticated API and browser
console. The `cellar-dashboard` binary serves the console; the `Console` library
supports application-owned hosting. Explore nodes and cells, inspect data,
manage background work and reconcile durable operation receipts.

The [dashboard plan](https://github.com/crabbuild/cellar/blob/v0.2.0/docs/design/003-fleet-dashboard.md) records scope,
verification and deployment limits. You supply the hosting infrastructure.

[Run](#run-the-dashboard) · [Access](#configure-access) ·
[Resources](#resource-behavior-and-limits) · [Embed](#embed-the-console) ·
[Event delivery](#event-delivery) · [Stop receipts](#node-stop-receipts)

![The browser calls an authenticated console API, which routes to the cell owner and stores management receipts in a separate audit database.](https://raw.githubusercontent.com/crabbuild/cellar/v0.2.0/docs/diagrams/management-requests.svg)

The Vite/React/shadcn app and its authenticated API share an origin. Resource
operations run through the owner; the console never opens cell SQLite files.
A separate audit database records management intent and outcomes. Inspect
receipts after an ambiguous response; mutations are never automatically replayed.

## Run the dashboard

Build browser assets in `packages/console/` with `npm ci && npm run build`. Copy
`console.example.json` to a private location and configure the fleet bucket,
optional endpoint and region. Paths resolve relative to that configuration.
Set `assets` to the dashboard's built `dist` directory. `local_store` may replace
`bucket` to inspect an existing development object-store database; never point
it at a cell's SQLite state. Use a private, writable path for `audit`.

Provide at least 32 bytes of randomly generated token material through the
environment variable named by each user's `token_env`. The configuration stores
only that variable name. The browser holds its access token in memory.

```sh
cargo run -p cellar-admin --bin cellar-dashboard --locked -- \
  --config /path/to/console.json
```

Open the configured address and enter the token. For frontend development, run
`npm run dev` in `packages/console/`; Vite proxies `/api` to `127.0.0.1:4174`. Add the
browser's exact origin to `origins`. No cross-origin API access is enabled.
For remote access, terminate TLS at your authenticated deployment boundary and
configure the external origin. The private Cellar peer listener stays private.

## Configure access

Permissions are independent per fleet: `metadata_read`, `data_read`,
`data_write`, `operate`, `configure`, `fleet_topology`, `fleet_cancel`, `fleet_register`, `fleet_capacity`, and `fleet_maintenance`. Resource operations resolve declared
application bindings on the server before routing. Do not distribute tokens
with grants broader than the operator needs. The service currently uses static
host-configured principals; applications can construct `Console` with their own
explicit principal provisioning.

## Managed Raft maintenance

`POST /api/v1/fleets/{fleet}/raft/nodes/{node}/prepare-maintenance` requires
`fleet_maintenance`; cancellation at `cancel-maintenance` requires `fleet_cancel`.
Both record durable audit intent before backend dispatch. `GET
/api/v1/fleets/{fleet}/raft/maintenance/{operation}` requires `metadata_read` and
performs no execution or metadata mutation. Configure and retain the explicit
Node-owned `RaftFleetControl::start_maintenance_service` in the embedding host;
HTTP requests and ordinary dashboard construction do not start a controller.

The CLI supports prepare/cancel/status and independent stop/return/resume grants
with read-only waiting. `POST /nodes/{node}/maintenance-actions` requires
`fleet_stop` for stop, `fleet_maintenance` for return, and both `fleet_maintenance`
and `fleet_capacity` for resume. Each grant is audited before dispatch. Stop
waits for signed joined offline confirmation; return exposes canonical retained
startup context; resume waits for verified M9 and terminal operator completion.
The platform starts the retained process separately. Grace/rolling/second-failure
policy and extent-backed fleet lifecycle proofs remain unfinished. See the
[operator workflow](https://github.com/crabbuild/cellar/blob/v0.2.0/docs/design/multi-raft/fleet-operations/operator-workflows.md#intact-maintenance-operator-workflow)
for payload scope, grants, reconciliation and current limits.

## Managed Raft placement operations

The SDK, admin API and dedicated `cellar raft fleet` CLI expose durable
keep-set rebalancing, operation status, paginated movement admissions, wait and
cancellation. Enable this interface explicitly; ordinary dashboard fleets have
no Raft mutation adapter. The console's **Cell groups** pages appear only when
`/raft/status` succeeds and submit the same JSON request bodies as the CLI.

`GET /api/v1/fleets/{fleet}/raft/inventory?limit=N` requires `metadata_read`.
It returns the catalog's namespaces, nodes and up to `N` group histories
(default 256, at most 1,024), with `truncated` set when more remain. An embedded
server with a node observer adds bounded live samples for the groups its node
hosts; replicas elsewhere appear only through catalog membership. The response
is an observation, not a readiness or placement proof.

`GET /api/v1/fleets/{fleet}/raft/groups/{group}/cells?start=R&limit=N` requires
`metadata_read`. It lists up to `N` applied cells (default 100, at most 256) of
one live group from manifest rank `R`, with each cell's manifest sequence,
logical size and last mutating log position, plus `next` when more remain. The
serving node's own replica answers at its applied index, so a follower may lag
the leader; a group the node does not host is `unavailable`, not empty.

Raft cell groups compile their application rather than adopting a published
package, so the bucket holds no deployment pointer. An embedding host declares
the inventory with `FleetClient::with_declared_applications`; the application
pages then serve those manifests at revision `declared`, and cron schedules are
read-only. Point the client's bucket at the nodes' `--bucket` scope, whose node
leases and peer secret route SQL, KV, Queue, workflow and cron calls to the
voters. Workflow instances are listed from the groups that host the workflow
class, through the same serving-replica view as the cells route.

For an existing managed fleet, add `raft` to its private dashboard configuration:

```json
{
  "cluster_id": "01010101010101010101010101010101",
  "incarnation_id": "50505050505050505050505050505050",
  "coordination_prefix": "hosts/",
  "namespaces": [
    {
      "namespace_id": "02020202020202020202020202020202",
      "schema_digest": "0303030303030303030303030303030303030303030303030303030303030303",
      "catalog_prefix": "raft/",
      "scope": "bucket",
      "managed": true,
      "image_storage": "Materialized",
      "minimum_durability": "Quorum",
      "group_directory": {
        "max_groups": 1000000,
        "max_mutations": 1000000,
        "max_cached_pages": 64,
        "max_cache_bytes": 4194304,
        "operation_timeout_ms": 5000
      }
    }
  ]
}
```

These are example identities: use the original cluster, fleet incarnation,
namespace schema and storage prefixes. Supply the complete rooted namespace
inventory, including previously imported namespaces with their original
`managed` setting. Set `image_storage` to the original immutable namespace choice,
`Materialized` (the default when omitted) or `Extents`, and `minimum_durability`
to the namespace's minimum, `Quorum` (the default when omitted) or `S3`.
Connecting with the wrong choice for either refuses without changing the Root. `bucket` resolves namespace metadata within the fleet's bucket
prefix; explicit `store_root` is for deployments whose existing namespace metadata
is outside that prefix. Connection opens existing roots and verifies inventory;
it never initializes a missing fleet or namespace. A separately started,
node-owned topology service must execute admitted work with trusted deployment
resource inputs. This server connection does not start that service.

Grant `metadata_read` for observation, `fleet_topology` for rebalance admission,
and `fleet_cancel` for cancellation. Neither `operate` nor `configure` grants
these mutations. The authenticated principal supplies the audit identity;
request bodies cannot impersonate another principal. Each mutation is audited
before dispatch. An exact retry reconciles the real catalog even when an earlier
audit entry exists. A confirmed historical admission cannot be downgraded by a
later unconfirmed retry.

See the [runnable operator workflow](https://github.com/crabbuild/cellar/blob/v0.2.0/docs/design/multi-raft/fleet-operations/operator-workflows.md#delivered-keep-set-workflow)
for commands, catalog-generation pins, API routes and retry semantics. This
delivery also exposes explicit node registration, qualification and activation.
Grant `fleet_register` for descriptors and `fleet_capacity` only to a trusted
deployment authority that may attest platform limits. These grants do not imply
one another or grant rebalancing. Qualification and activation require an
embedded server to install a running observer using
`RaftFleetControl::with_node_observer`; the standalone existing-root connection
has no observer and returns `unsupported` for these two commands. The adapter
still owns live authenticated probes and complete inventory checks. Operator
attestations are explicit trust, not kernel measurements or an infrastructure
provider. See the [add-capacity workflow](https://github.com/crabbuild/cellar/blob/v0.2.0/docs/design/multi-raft/fleet-operations/operator-workflows.md#delivered-add-capacity-workflow)
for request files, exact retries and the distinction between historical admission
and current readiness.

Graceful node departure adds independent `fleet_evacuate`, `fleet_remove` and
`fleet_stop` grants. Complete a keep-set redistribution excluding the node,
then exclude it, prepare the complete-inventory finalization fence, explicitly
request the exact process stop, and consume its signed joined closure in terminal
removal. The embedding server must additionally configure
`RaftFleetControl::with_removal_verifier` with a `FleetGroupArchiveVerifier`.
Its explicit replay options supply private bounded materialized/extent inventories,
page limits and node-shared archive, checkpoint, tail and scratch pools. Never
supply a live node's inventory. Each proof downloads the complete group checkpoint
and replays its contiguous committed tail. An exact acquire intent is journaled
before S3 mutation, and restart restores its original fixed cut and allocation.
Entered physical work retains page/image ownership and memory admission after
cancellation; physical inventory quarantine still refuses verification. Persistent
holds remain retained until an explicit owner can fence users and join their work;
dropping a controller or timing out does not release remote retention.
Standalone existing-root connections cannot perform live proof or dispatch stop.
Status and exact committed receipt reconciliation remain metadata operations.
See the [departure workflow](https://github.com/crabbuild/cellar/blob/v0.2.0/docs/design/multi-raft/fleet-operations/operator-workflows.md#evacuate-and-permanently-remove-a-node)
for CLI syntax, restart behavior and retained reservation reporting. Removal
retains volumes and archives.

Operator split and merge preparation uses `RaftFleetControl::with_transition_preparer`.
Configure a private `FleetGroupArchiveVerifier` and a shared `CellGroupRecoveryPool`
on the embedding management server. The request identifies an admitted plan.
The server selects its archive cuts and returns the preparation digest for the
separate seal authorization request.

The `fleet_cancel` grant also authorizes node `cancel-evacuation`. Before
finalization this is a metadata operation. Afterwards the server owns an exact
process-fence RPC and requires its synced acknowledgement before Ready and slot
release. Cancellation refuses after stop acceptance or permanent quarantine. Keep the child
fence ID across changed-root parent requests; never treat a timeout as successful
cancellation. Ready invalidates old capacity and retains all resource charges.
Historical retries need no live observer and cannot rewrite later node state.
See [cancel and restart](https://github.com/crabbuild/cellar/blob/v0.2.0/docs/design/multi-raft/fleet-operations/operator-workflows.md#cancel-and-restart-a-departure)
for the audited recovery sequence and identity rules. In-place certificate
refresh, maintenance/rejoin, resize and infrastructure provisioning remain
separate delivery work.

## Validate changes

Run the service tests from the repository root:

```sh
cargo test -p cellar-admin --locked
```

API tests cover fleet isolation, authorization, origin rejection, 10,000-cell
pagination, event permissions, durable operation deduplication and receipt
reconciliation. Browser fixture tests cover navigation, permissions, resource
controls, ambiguous outcomes, responsive views and keyboard focus. Native tests
verify SQL/KV/Queue state across graceful handoff and forced owner closure; shutdown
receipts cover handoff, preserve, cancellation and deadline expiry. A standalone
process test verifies cron adoption and a joined stop receipt. See the plan for
the complete verification record and test-environment limits.

## Resource behavior and limits

Resource operations use the authoritative owner and retain explicit outcomes.
The following limits apply to the console unless stated otherwise.

### Cell filesystem usage

`GET /api/v1/fleets/{fleet}/cells/{scope}/filesystem` requires that fleet's
`data_read` permission and samples the current owner through a signed RPC.
`cellar::fleet::management::FleetClient::filesystem(scope)` exposes the same owner
route for application-owned management services, which supply operator
authentication and permission checks themselves.

The response includes the cell epoch, sampling time, current class capability,
captured byte/inode/handle quotas, revision, logical/allocated usage, retained
unlinked data, discarded chunk allocation, and live handle/pin counts. Integers
are canonical decimal strings. It includes no file names, contents or host
paths. `usage: null` means the database has no initialized filesystem; sampling
does not create one or construct the application cell instance. Disabled class
policy and existing persisted usage are reported separately.

Accounting is read-only and bounded to one million SQLite VM steps, a 100 ms
progress-callback time budget and at most 4096 registry records. Over-budget,
unreachable and invalid owner observations return 503 through the console API;
they never become an empty filesystem. Replies are capped at 16 KiB. Unlinked
allocation can remain pinned by open handles, and lowered quotas can be below
persisted usage. These content-chunk counters do not include SQLite/WAL/LTX
overhead or promise that all retained bytes can be reclaimed immediately.

### Cell filesystem browsing

`POST /api/v1/fleets/{fleet}/cells/{scope}/filesystem/browse` requires
`data_read` and reads one bounded, read-only view of a cell's files. The body
is `{"op":"usage"}`, `{"op":"list","path":"/dir","after":CURSOR}` or
`{"op":"read","path":"/file","offset":"0","length":N}`. A listing returns the
path's metadata and, for a directory, up to 256 entries with an opaque cursor;
a read returns up to 64 KiB as base64 with an `eof` flag. Both carry the
filesystem revision. A missing path, a non-directory prefix or an unreadable
mode returns `{"op":"refused","errno":...}` rather than an HTTP error. Names
that are not UTF-8 are listed with their exact bytes in `name_base64` and are
not addressable by path. Requests never initialize, open or change the
filesystem, and use the same work budget as usage sampling.

A Raft-hosted class answers from a quorum-confirmed image of its group without
appending a command; browsing an unknown cell is not found and never enrolls it.
Its class must register a filesystem policy. Other cells answer from their
current owner. `cellar::fleet::management::FleetClient::filesystem_browse`
exposes the same route. `GET /api/v1/fleets/{fleet}/filesystem/cells?class=`
requires `metadata_read` and pages a class's cells from Raft group replicas or
bucket ownership records.

### Cell WebSocket sessions

`GET /api/v1/fleets/{fleet}/cells/{scope}/websockets?limit=N&after=CURSOR`
requires `data_read` and pages a shared-group cell's hibernatable sessions in
id order, up to 100 at a time. Each session reports its id, owner node,
protocol, tags, open time, attachment size and whether it was lost; event
tokens and attachment bytes never leave the cell. The page also counts live and
lost sessions and shows the automatic response pair. The read comes from a
quorum-confirmed image without appending a command. Cells owned through bucket
leases keep sessions in their owner process and return 400.
`cellar::fleet::management::FleetClient::websocket_sessions` exposes the same
route.

### Blob buckets

`POST /api/v1/fleets/{fleet}/resources/action` accepts `blob_list`
(`prefix`, `cursor`, `delimiter`), `blob_head` and `blob_get` (`key`) with
`data_read`, and `blob_delete` (`key`) with `data_write`. The binding names a
deployed `blob_bucket`; keys use the binding's own key space in the fleet
bucket, as Worker bindings do. Listings return 100 objects with their records.
`blob_get` returns at most 4 MiB as base64 and sets `truncated` for a longer
object. Deletes are audited operations; deleting a missing key succeeds.

### SQL and schema inspection

Read-only SQL is enforced by SQLite's authorizer, including CTEs and PRAGMAs.
Console queries have a 64 KiB input limit, 1,000 rows per result, a 1 MiB value
budget and a VM-work/time budget. Read/write queries are atomic. Exports contain
only returned results. These console limits do not change CLI SQL behavior.
Schema and column browsing use the same enforced read-only console. Migration
history pages read only approved bookkeeping tables, without creating absent tables.
Queue previews cap payload bytes before loading message bodies and report truncation.

### Conditional KV edits

KV console inspection caps values at 1 MiB before reading blob contents. Larger
values report `valueOmitted`, size, metadata, expiry and revision. Conditional
`kv_edit` and `kv_delete_if` require both data read and data write permissions.
Conditional requests also carry the inspected binding identity; deployment
rebinding is rejected before dispatch, so a draft cannot cross namespaces.
A decimal-string revision identifies the inspected live key; `null` requires
absence.

All namespace puts, including SDK, bulk and older operator writers,
assign a new persisted revision. The owner rechecks the condition in the write
transaction, including expiration after asynchronous blob publication.

`preserve` keeps the exact stored expiry; `never` clears it; `at` uses absolute
Unix milliseconds. Metadata is JSON text or absent, preserving JSON `null`.
Definite conflicts return HTTP 409 and audit `rejected`; transport failures retain
`outcome_unknown`. Existing unconditional SDK and CLI signatures remain unchanged.

The browser does not retry mutations automatically. Conditional editing requires
all fleet owners to run the revision-aware framework. Mixed old/new framework
ownership is not qualified: older runtimes can mutate values without advancing
revisions. Complete the framework rollout before enabling these console edits.

### Workflow discovery and history

Workflow discovery reads a bounded page of retained application workflow cells
through their owners. It reports continuation and unavailable observations, and
may return an empty matching page with a continuation. History uses event IDs.
Non-JSON structured outputs retain an encoded structured-clone representation.
Definition graphs preview declared steps and branches before a run. The execution
explorer separates generations and offers a recorded path, activity timeline,
input/output inspector and the definition snapshot captured for that run. See
[workflow definitions and inspection](https://github.com/crabbuild/cellar/blob/v0.2.0/docs/08-asynchronous-work.md#visual-definitions-and-execution-inspection)
for publishing diagrams and explicitly recording step inputs.

The explorer adds pinned step snapshots, recorded duration overlays and side-by-side
run/definition comparisons. `history_search` requires `data_read` and scans at most
64 events per request, with explicit continuation even on an empty matching page.
Search results retain redaction; oversized data fields are explicitly omitted from
search hits and remain available through ordinary history. History pages include
the owner scope so the browser cannot merge a rebound binding's earlier events.

Changes to an existing workflow require its observed execution generation. After
a restart, inspect the new execution before issuing another control.

### Cron configuration and adoption

Cron preview uses the same five-field UTC parser as scheduling. The separate
schedule editor requires `configure`, checks the observed deployment and schedule
revisions, and conditionally writes a configuration document. Overrides are keyed
by deployment prefix and declared expressions; a new version or changed declarations
supersedes an older override. Re-publishing identical declarations retains it.
The immutable executable, asset index and queue attachment are not rewritten.

The standalone fleet deployment watcher adopts schedule changes at its polling interval.
The `cellar dev` supervisor owns application reloads and disables that watcher;
its node reports the update as pending until the supervisor restarts it.
Embedded hosts explicitly reload `DeploymentGraph::load` and call `Node::adopt`.
Hand-built `LoadedDeployment` values use `cron_revision: None` for their declarations.
Saving returns acceptance; the node adoption table compares actual loaded revisions
and expressions, and reports unreachable/older nodes separately. Adoption does not
prove that an occurrence ran. An empty override retains the scheduling cell so it
can clear an old alarm. Workflow schedule declarations remain deployment configuration.

### Cron execution history

`GET /api/v1/fleets/{fleet}/applications/{application}/cron/executions` requires
`data_read`, with optional `before`, `limit` (1–100, default 50) and `expression`
filters. Only the primary application owns a scheduling cell. Reads are owner-routed
and do not arm schedules or create an absent journal. A signed
`inspection=cron_history_v1` query is refused by older entrances before dispatch;
new entrances reuse the cancellable owner-routed `__cronHistory` RPC. Older
owners refuse this unsupported RPC instead of interpreting a legacy fetch as arming.

The scheduling cell's SQLite journal and output gate retain the last 256 actual attempts with configuration identity, occurrence, attempt,
start/end timing, duration, handler result kind, failure and drained background-error
count. `started` without completion evidence may be running or interrupted; a retry
request does not prove another attempt occurred. Attempt numbering follows the
existing activation-local retry state; record IDs distinguish all retained attempts.

`workflow_accepted` confirms only the
create request, with a linkable instance ID. Old framework executions are not
backfilled. Removing a schedule retains inspection access; anonymous `/do/` access
to cron cells is refused. These observations do not change retry or replay policy.

### Queue previews

Queue console peek snapshots add observation time, total delivery attempts (including
a recorded lease), lease activity/expiry/generation and transfer provenance. They
remain non-consuming and bounded by the existing 512 KiB payload preview budget.
Dead-letter acceptance resets age and attempts in the receiving queue; the panel
explicitly distinguishes these from unretained earlier source-queue history.

### Node controls and cell eviction

Node controls use signed private requests with process-generation
preconditions. Balancing preferences propagate through node leases; acceptance of
a preference does not prove that every donor has observed it. Embedded hosts
without a deployment watcher report reload as unavailable. Cell eviction also
checks the observed ownership epoch inside the serial core and waits for the
existing eviction proof and completion. It releases residency, preserves data,
and does not promise that later demand will leave the cell inactive.
The live node cell view scans at most 100 routing records per page and reports
locally observed alarms; it is not a fleet-wide alarm history.

Resource routing checks the observed owner and at most 128 node lease records,
retaining up to four current compatible entrances. Exhausting that sample means
availability is unknown, not that the fleet is empty.

## Embed the console

Library callers supply `Console::domain`, construct storage clients within that
domain, and keep its executor alive until `domain.shutdown().await` completes.
Each request enters the domain explicitly; no global Cellar host is installed.

## Event delivery

Cells expose outbox lanes and root event-state gauges; node pages expose
generation-pinned host event metrics. Stream workspaces resolve deployed
bindings and provide bounded catalog discovery, non-consuming event reads,
producer watermarks and subscription inspection. An explicit fleet inspection
walks one bounded root-directory page with at most four concurrent owner probes;
it includes undispatched sources and catalog/stream identities beyond deployed
bindings. Page gauges exclude unavailable roots and never claim whole-fleet
completeness. Metadata sheets page retained resources, producers and source
operation history; exact-resource terminal proof is independent of resource grants.
Payload reads are explicit;
payload JSON text and decimal-string counters preserve large integer values.

Reads require `data_read`. Outbox retry and subscription pause/resume additionally
require `operate`; subscription reset/delete, source destruction/recreation and
stream retirement also require `data_write`. Destruction and retirement reviews
require exact identity confirmation and an explicit loss or coordination
attestation. Acceptance is distinct from completed cleanup. Source cleanup can
be explicitly continued only with the original persisted request and operator;
ordinary writes are never automatically replayed.
Stream actions recheck the current binding's read/administer capability and
native grant. Mutation reviews pin the observed source revision or subscription
identity and require a reason. Retirement pins the observed configuration
revision; source lifecycle pins the observed producer incarnation. Native receipts use a principal-bound operator identity and reconcile only the exact locally recorded request. The Operations
page links to receipt lookup after navigation or reload; lookup never replays a
mutation. Cold inspection can activate a cell and progress existing work.

Raft-hosted cells answer outbox status, audit, event-state gauges and source
metadata from a quorum-confirmed image of their group without appending a
command; inspecting an unknown cell is not found and never enrolls it. Outbox
retry commits through the owning group. Source destruction and recreation are
refused for shared-group cells, and their resource and producer pages are
unavailable. The fleet inspection walks Raft-hosted business classes before the
bucket's root directory.

See [console scope and verification](https://github.com/crabbuild/cellar/blob/v0.2.0/docs/design/006-event-console.md) and the
[SDK event-delivery contract](https://github.com/crabbuild/cellar/blob/v0.2.0/docs/26-event-delivery.md).

## Node stop receipts

After live capability inspection, operators can request handoff and stop, or stop
with ownership preserved for the same node's restart. The console does not start
a replacement process. Each request captures the observed process generation and
a unique operation ID; the node durably records acceptance before requesting its
existing bounded shutdown driver.

Receipts report drain progress, the returned `ShutdownReport`, and whether the
host joined its owned work. Only complete required phases plus the host join
produce a completed receipt. Forced cancellation, deadline expiry and missing
receipts remain distinct. The host publishes the final receipt through a separate
reporting domain after the serving domain joins. Failed publication leaves the
last observation; process exit or an unreachable listener is never substituted
for proof.

Open **Operations → Inspect stop receipt** to read and reconcile an outcome after
the node has disappeared or the console has restarted. Receipt identities include
the console actor so two operators' request IDs cannot collide. Inspecting a
receipt never repeats the stop request, and a late acceptance cannot overwrite a
reconciled completion. Keep the fleet bucket available during shutdown.
