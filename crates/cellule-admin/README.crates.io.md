<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# cellule-admin

Inspect and manage Cellule fleets through a browser console and an authenticated HTTP
API.

[Design](https://github.com/crabbuild/cellar/blob/v0.5.0/docs/design/management-console.md) · [Browser app](https://github.com/crabbuild/cellar/blob/v0.5.0/packages/console/README.md) · [Operate a fleet](https://github.com/crabbuild/cellar/blob/v0.5.0/docs/17-operations.md) · [Raft fleets](https://github.com/crabbuild/cellar/blob/v0.5.0/docs/design/multi-raft/fleet-operations.md)

![The browser holds a token in memory and calls the console API. The API checks origin and grants, then sends a signed request to the cell owner, which reads or changes the cell's SQLite database. The API also reads fleet metadata and writes intents and receipts to its own audit database.](https://raw.githubusercontent.com/crabbuild/cellar/v0.5.0/docs/diagrams/management-requests.svg)

The crate ships the `cellule-dashboard` binary, and a library for hosting the same
console in your own server.

## Run it

Build the browser app, then copy [`console.example.json`](https://github.com/crabbuild/cellar/blob/v0.5.0/crates/cellule-admin/console.example.json) to a
private place and set your bucket:

```sh
(cd packages/console && npm ci && npm run build)

export CELLULE_DASHBOARD_TOKEN="$(openssl rand -hex 32)"
cargo run -p cellule-admin --bin cellule-dashboard --locked -- \
  --config /path/to/console.json
```

```text
Cellule dashboard listening on http://127.0.0.1:4174
```

Open the address and enter the token. The same token works for the API:

```sh
curl -s http://127.0.0.1:4174/api/v1/session \
  -H "authorization: Bearer $CELLULE_DASHBOARD_TOKEN"
```

The process runs outside your nodes. It needs the bucket, a route to the nodes'
internal addresses, and a writable directory for its audit file.

`GET /.well-known/cellule/health` answers without a token, for a load balancer or a
supervisor. It says that the console runs, not that a fleet is healthy. On SIGTERM, the
process finishes the requests that it has, then exits.

## Configure it

```json
{
  "listen": "127.0.0.1:4174",
  "assets": "../../packages/console/dist",
  "audit": "console-audit.sqlite",
  "origins": ["https://console.example.com"],
  "fleets": [{
    "id": "production", "name": "Production", "environment": "Production",
    "bucket": "s3://cells/production", "region": "us-east-1"
  }],
  "users": [{
    "id": "ada", "token_env": "CELLULE_DASHBOARD_TOKEN",
    "grants": {"production": ["metadata_read", "data_read"]}
  }]
}
```

Paths are relative to the configuration file. An unknown field stops the process.

| Field | Meaning |
| --- | --- |
| `listen` | Address of the API and the browser app. Plain HTTP |
| `assets` | The built browser app |
| `audit` | SQLite file for the operation log. Keep it on a persistent, private disk |
| `origins` | Exact browser origins that may call the API, such as your external URL |
| `fleets[].id` | Name used in URLs and grants: letters, digits, `-` and `_` |
| `fleets[].bucket`, `endpoint`, `region` | Fleet storage. `region` is `us-east-1` when unset |
| `fleets[].local_store` | A development object store, in place of `bucket`. Never a cell's own SQLite file |
| `fleets[].allow_public_peers` | Call nodes that advertise a public address |
| `fleets[].exclusion_directory` | Enables [disk retirement](#retire-a-disk) for a protected fleet |
| `fleets[].raft` | Connects to an existing [Raft fleet catalog](#manage-a-raft-fleet) |
| `users[].token_env` | The variable that holds this user's token, at least 32 bytes |
| `users[].grants` | Permissions for each fleet |

## Grant access

No permission implies another. Give each person the least that they need.

| Role | Grants |
| --- | --- |
| Look at fleet health | `metadata_read` |
| Support, with access to customer data | `metadata_read`, `data_read` |
| On-call operator | `metadata_read`, `data_read`, `operate` |
| Application owner | The above, with `data_write` and `configure` |
| Raft fleet operator | The above, with the `fleet_*` permissions for each step |

The [permission table](https://github.com/crabbuild/cellar/blob/v0.5.0/docs/design/management-console.md#permissions) says what
each one allows. Configuration is read once, so restart the process to change a grant
or revoke a token.

## Use the API

Every route below starts with `/api/v1/fleets/{fleet}`.

| Route | Purpose | Permission |
| --- | --- | --- |
| `GET /nodes`, `/nodes/{node}` | List and inspect nodes | `metadata_read` |
| `POST /nodes/{node}/action` | Live state and busy cells, or node controls | `metadata_read` to look, `operate` to change |
| `GET /nodes/{node}/stops/{generation}/{actor}/{operation}` | Receipt of a node stop | `metadata_read` |
| `GET /cells`, `/cells/{scope}` | List and inspect cells | `metadata_read` |
| `GET /cells/{scope}/filesystem`, `/websockets`, `/event-state` | Look inside a cell | `data_read` |
| `GET /applications`, `/applications/{application}` | Deployed applications and bindings | `metadata_read` |
| `POST /resources/action` | SQL, KV, Blob, Queue and Workflow | `data_read`, `data_write`, or both |
| `GET`, `POST /applications/{application}/cron` | Read or change schedules | `metadata_read`, `configure` |
| `POST /cells/{scope}/outbox`, `/streams/{application}/{binding}/action` | Retry, pause or retire event delivery | `data_read`, with `operate` or `data_write` |
| `GET /operations` | [Search the recorded changes](#read-the-operation-log) | `metadata_read` |
| `/raft/...` | Raft fleet operations | `metadata_read`, or one `fleet_*` permission |

[lib.rs](https://github.com/crabbuild/cellar/blob/v0.5.0/crates/cellule-admin/lib.rs) lists every route.

A change carries an `operation_id` that you choose. Stop a node, for example:

```sh
curl -s http://127.0.0.1:4174/api/v1/fleets/production/nodes/node-a/action \
  -H "authorization: Bearer $CELLULE_DASHBOARD_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"generation": "'"$GENERATION"'", "operation_id": "stop-a-1",
       "action": {"stop": {"operation_id": "stop-a-1", "mode": "handoff"}}}'
```

Take `GENERATION` from `GET /nodes/node-a`. It names one run of the process, so the
request cannot stop a node that has restarted since you looked.

| Reply | Meaning |
| --- | --- |
| 200 with `result` | Done, or accepted. `operation.status` says which |
| 200 with `error`, or with `failure` for events | The change failed. It **may have happened** unless `operation.status` is `rejected` or `not_submitted` |
| 200 with `"replayed": true` | This ID was used before. Nothing was sent again |
| 400 | A read failed, the request is invalid, or its ID was used with a different body. No change was sent |
| 401, 403 | Unknown token. Missing permission, unlisted origin, or unknown fleet |
| 409 | The key or binding changed after you read it |

## Read the operation log

The newest change comes first. Find what failed at the checkout in the last day, for
example:

```sh
curl -sG http://127.0.0.1:4174/api/v1/fleets/production/operations \
  -H "authorization: Bearer $CELLULE_DASHBOARD_TOKEN" \
  -d status=failed,outcome_unknown -d within_ms=86400000 -d search=checkout
```

| Parameter | Keeps |
| --- | --- |
| `status` | Records with one of these statuses, separated by commas |
| `search` | Records with this text in the target, action, user or operation ID |
| `within_ms` | Records that started at most this many milliseconds ago |
| `limit`, `cursor` | One page of up to 100 records, after the `next_cursor` of the last page |

`counts` in the reply covers the whole log of the fleet, whatever the parameters keep.

| `status` | Meaning |
| --- | --- |
| `outcome_unknown` | Sent, with no answer that settles it. Inspect the target, then decide |
| `accepted` | A node took the request and is still working |
| `succeeded`, `incomplete`, `failed` | The final receipt, or a direct reply |
| `rejected` | Refused, with proof that nothing changed |
| `not_submitted` | Never sent, because it was invalid or out of date, or no node could be reached. Nothing changed |

A Raft change records `accepted`, or the stage it reached, such as `verifying` or
`admitted`. A repeat that gets no answer keeps that record. A wake settles the record
of a park whose answer was lost: `superseded` if the park never took effect.

The log records who, what and when, such as `workflow_terminate` on
`shop/CHECKOUT/order-42`. It never holds SQL text, KV or object keys, values or tokens.
The console never deletes a record, so back up the audit file and watch its size.

## Manage a Raft fleet

Set `raft` on a fleet to connect to a catalog that already exists:

```json
{
  "cluster_id": "...",
  "incarnation_id": "...",
  "coordination_prefix": "raft/control",
  "namespaces": [{
    "namespace_id": "...", "schema_digest": "...",
    "catalog_prefix": "raft/orders",
    "image_storage": "Extents", "minimum_durability": "Quorum",
    "group_directory": {
      "max_groups": 10000, "max_mutations": 100000, "max_cached_pages": 64,
      "max_cache_bytes": 4194304, "operation_timeout_ms": 5000
    }
  }]
}
```

Every value must match the existing namespace. Connecting never creates or changes one.
Then use the **Cell groups** pages, or `cellule raft fleet` against this server.

The standalone binary reads the catalog and records requests. These steps need live
Raft access, so run the console inside your own Raft host:

| To | Call |
| --- | --- |
| Show live replicas and their cells | `RaftFleetControl::with_node_observer` |
| Prove a removal | `RaftFleetControl::with_removal_verifier` |
| Split and merge groups | `RaftFleetControl::with_transition_preparer` |
| Run maintenance steps | `RaftFleetControl::start_maintenance_service` |

Without that service a maintenance request stays `requested`. The **Raft nodes** page
shows it on its node, with the operation ID that its steps and cancellation take.

Without a transition preparer the server admits a split or merge, but cannot prepare it.
Until it finishes or is cancelled, no park or maintenance starts. Cancel it here, or
prepare it on a server that has one.

## Retire a disk

A [protected fleet](https://github.com/crabbuild/cellar/blob/v0.5.0/docs/design/fleet-durability.md#protected-profile) proves
that nobody needs a disk before you erase it. Set `exclusion_directory` and grant
`fleet_retire`, then follow [`tools/fleet_retire.py`](https://github.com/crabbuild/cellar/blob/v0.5.0/tools/fleet_retire.py). The
console never erases a disk itself.

## Embed it

```rust
use cellule::{fleet::management::FleetClient, sdk::ExecutionDomain};
use cellule_admin::{AuditStore, Console, Fleet, FleetInfo, Permission, Principal};

let domain = Arc::new(ExecutionDomain::new(tokio::runtime::Handle::current()));
let app = domain
    .run(async {
        let bucket = cellule::fleet::bucket_client("s3://cells/production", None, "us-east-1")?;
        let id = "production".to_string();
        let info = FleetInfo { id: id.clone(), name: "Production".into(), environment: "Production".into() };
        let grants = BTreeMap::from([(id.clone(), vec![Permission::MetadataRead])]);
        cellule_admin::router(Console {
            domain: domain.clone(),
            fleets: BTreeMap::from([(id, Fleet { info, client: FleetClient::new(bucket, false) })]),
            principals: vec![Principal::new("ada".into(), &token, grants)?],
            audit: AuditStore::open(Path::new("/var/lib/console/audit.sqlite"))?,
            assets: "/srv/console".into(),
            origins: vec!["https://console.example.com".into()],
        })
    })
    .await??;
axum::serve(listener, app).await?;
domain.shutdown().await;
```

Create the storage client inside the domain, and shut the domain down last.

## Keep it safe

- Put TLS in front of it. The process speaks plain HTTP.
- Never expose the nodes' internal listener to browsers. Only this process needs it.
- Protect the audit file. It shows who changed what.
- Grant `data_read` as carefully as database access: it reveals customer data.

## Test it

```sh
cargo nextest run -p cellule-admin --locked
```

The tests start no fleet. To try the console against real cells, run a project under
`cellule dev` and set `local_store` to its `.cellule/dev/objects.sqlite3` file.
